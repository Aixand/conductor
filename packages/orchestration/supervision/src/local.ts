import { isAbsolute } from "node:path";
import { openLocalConversationService } from "@conductor/conversation/local";
import { hash, openWorkspaceScope } from "@conductor/conversation/scope";
import { SupervisionError, SupervisionService } from "./index.js";

export async function openLocalSupervision() {
  const directory = process.env.CONDUCTOR_STATE_DIR;
  const workspace = process.env.CONDUCTOR_WORKSPACE;
  if (!directory || !isAbsolute(directory) || !workspace) {
    throw new SupervisionError(
      "configuration",
      "Set CONDUCTOR_STATE_DIR and CONDUCTOR_WORKSPACE for the supervision host.",
    );
  }
  const { scope } = await openWorkspaceScope(
    workspace,
    process.env.CONDUCTOR_AUTHORITY,
  );
  const conversations = await openLocalConversationService();
  try {
    const service = new SupervisionService({
      directory,
      scope: `supervision:${hash(scope)}`,
      conversations,
    });
    return {
      service,
      close() {
        service.close();
        conversations.close();
      },
    };
  } catch (error) {
    conversations.close();
    throw error;
  }
}
