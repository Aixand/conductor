import { createHash } from "node:crypto";
import { realpath, stat } from "node:fs/promises";
import { isAbsolute, relative, sep } from "node:path";
import type { OperationPolicy } from "@conductor/operations/sentinel";
import { id } from "./contracts.js";
import type { ConversationTurnSpendOptions } from "./turn-spend.js";

export const SUPERVISION_OPERATION_PREFIX = "supervision:";

export function suiteDelegationScope(chatScope: string) {
  return `suite-delegation:${chatScope}`;
}

export class ConversationError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "ConversationError";
  }
}

export class FundedProviderWait extends ConversationError {
  constructor(
    readonly retryAfterSeconds: number,
    readonly queueExpiresAt?: number,
  ) {
    super(
      "delegation_provider_retry_waiting",
      `Retry this funded OpenRouter turn in ${retryAfterSeconds} seconds.`,
    );
  }
}

export async function openWorkspaceScope(
  path: string,
  authority = "standalone",
) {
  const workspace = await realpath(path);
  if (!(await stat(workspace)).isDirectory()) {
    throw new ConversationError(
      "workspace_scope",
      "The workspace must be a directory.",
    );
  }
  return { workspace, scope: JSON.stringify([id.parse(authority), workspace]) };
}

export function isWithin(root: string, path: string) {
  const child = relative(root, path);
  return child !== ".." && !child.startsWith(`..${sep}`) && !isAbsolute(child);
}

export function assertWithin(workspace: string, path: string) {
  if (!isWithin(workspace, path)) {
    throw new ConversationError(
      "workspace_scope",
      "The working directory is outside the authorized workspace.",
    );
  }
}

export async function resolveWorkspaceDirectory(
  workspace: string,
  cwd: string,
) {
  assertWithin(workspace, cwd);
  const directory = await realpath(cwd);
  assertWithin(workspace, directory);
  if (!(await stat(directory)).isDirectory()) {
    throw new ConversationError(
      "validation",
      "The working directory must be a directory.",
    );
  }
  return directory;
}

export function hash(value: unknown) {
  const canonical = JSON.stringify(value, (_key, item) =>
    item && typeof item === "object" && !Array.isArray(item)
      ? Object.fromEntries(
          Object.keys(item)
            .sort()
            .map((key) => [key, item[key]]),
        )
      : item,
  );
  return createHash("sha256").update(canonical).digest("hex");
}

export function queueAdmissionScope(
  identity: string | undefined,
  scope: string,
  route: string,
) {
  if (!identity) return undefined;
  // A worker restarted without classification must not release a protected enqueue.
  return process.env.CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE ===
    undefined
    ? hash([identity, scope, route])
    : hash([identity, scope, route, "conversation_data"]);
}

export function requireTurnPolicy(options: {
  turnSpend?: ConversationTurnSpendOptions;
  policy?: OperationPolicy;
}) {
  if (
    options.turnSpend &&
    (!options.policy?.enforcementIdentity ||
      options.policy.enforcementIdentity !==
        options.turnSpend.policy.enforcementIdentity)
  )
    throw new ConversationError(
      "configuration",
      "Turn metering requires the same enforcing Sentinel policy as the conversation.",
    );
}

export function workerQueueScope(scope: string, meter?: string | null) {
  return meter == null ? scope : hash([scope, "queue-meter-v1", meter]);
}

// Rotating a credential preserves authority. A different meter, payer
// requirement or spending estimate must not inherit pending queue work.
export function queueMeterAuthority(options: ConversationTurnSpendOptions) {
  const {
    policy,
    meterActor,
    requirePayer,
    estimateTokens,
    estimateCost,
    estimateSource,
  } = options;
  return hash([
    options.sdkChat ? `${options.sdkChat}-queue-meter-v1` : "queue-meter-v1",
    policy.enforcementIdentity,
    meterActor,
    Boolean(requirePayer),
    estimateTokens,
    estimateCost,
    estimateSource,
  ]);
}
