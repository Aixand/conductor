import { delimiter } from "node:path";
import {
  ConnectConversationOwner,
  type ConnectRpc,
  connectRelay,
} from "@conductor/connect";
import { ManagerHost } from "@conductor/manager-suite";
import {
  type OperationPolicy,
  openSentinelPolicy,
  usageEstimateSchema,
} from "@conductor/operations/sentinel";
import {
  ConversationError,
  ConversationService,
  type FollowupAuthority,
  type SupervisedQueueAuthority,
} from "./index.js";
import { parseConversationStartFallbacks } from "./start-fallback.js";
import type { ConversationTurnSpendOptions } from "./turn-spend.js";

export type { ConversationTurnSpendOptions } from "./turn-spend.js";

function setting(name: string) {
  const value = process.env[name];
  if (!value) throw new ConversationError("configuration", `Set ${name}.`);
  return value;
}

export function configuredQuotaMaxAge(policy: OperationPolicy | undefined) {
  const quota = process.env.CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS;
  if (
    quota !== undefined &&
    (!policy || !/^[1-9][0-9]{0,3}$/.test(quota) || Number(quota) > 3600)
  ) {
    throw new ConversationError(
      "configuration",
      "Set Sentinel quota freshness to 1–3600 seconds and configure Sentinel.",
    );
  }
  return quota === undefined ? undefined : Number(quota);
}

export function configuredMcpToolInventory(
  policy: OperationPolicy | undefined,
) {
  const enabled = process.env.CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY === "1";
  if (enabled && !policy?.enforcementIdentity)
    throw new ConversationError(
      "configuration",
      "Native MCP tool checks require Sentinel enforcement.",
    );
  return enabled;
}

export async function openLocalConversationService(authorities?: {
  projectRelay?: ConnectRpc;
  followupAuthority?: FollowupAuthority;
  supervisedQueueAuthority?: SupervisedQueueAuthority;
}) {
  const policy = openSentinelPolicy();
  const quotaMaxAge = configuredQuotaMaxAge(policy);
  const access = process.env.CONDUCTOR_SENTINEL_CONVERSATION_ACCESS === "1";
  if (access && !policy)
    throw new ConversationError(
      "configuration",
      "Configure a Sentinel credential for conversation access.",
    );
  const descriptor = process.env.CONDUCTOR_CONNECT_FD;
  const relay =
    authorities?.projectRelay ??
    (descriptor ? connectRelay(Number(descriptor)) : undefined);
  const mcpToolInventory = configuredMcpToolInventory(policy);
  const fallback = process.env.CONDUCTOR_CONVERSATION_START_FALLBACKS;
  if (
    fallback !== undefined &&
    (relay || !policy?.enforcementIdentity || quotaMaxAge === undefined)
  )
    throw new ConversationError(
      "configuration",
      "Configure local ManagerHost, Sentinel enforcement, and quota freshness for startup fallback.",
    );
  const estimate = process.env.CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE;
  const owner = relay
    ? new ConnectConversationOwner(
        JSON.parse(setting("CONDUCTOR_CONNECT_ROUTE")),
        relay,
        Boolean(authorities?.projectRelay && mcpToolInventory),
        Boolean(authorities?.projectRelay && quotaMaxAge !== undefined),
        Boolean(authorities?.projectRelay && policy?.enforcementIdentity),
        Boolean(authorities?.projectRelay && estimate !== undefined),
      )
    : await ManagerHost.connect(setting("CONDUCTOR_MANAGER_DESCRIPTOR"));
  const turnSpend = configuredTurnSpend(
    policy,
    owner instanceof ManagerHost
      ? "local"
      : authorities?.projectRelay
        ? "project"
        : "unsupported",
  );
  return ConversationService.open({
    owner,
    workspace: setting("CONDUCTOR_WORKSPACE"),
    stateDirectory: setting("CONDUCTOR_STATE_DIR"),
    authority: process.env.CONDUCTOR_AUTHORITY,
    policy,
    accessPolicy: access ? policy : undefined,
    quotaMaxAge,
    startFallbacks:
      fallback === undefined
        ? undefined
        : parseConversationStartFallbacks(fallback),
    turnSpend,
    nativeLaunchSettings:
      process.env.CONDUCTOR_SENTINEL_NATIVE_LAUNCH_SETTINGS === "1",
    nativeToolInventory:
      process.env.CONDUCTOR_SENTINEL_NATIVE_TOOL_INVENTORY === "1",
    mcpReadiness: process.env.CONDUCTOR_SENTINEL_MCP_READINESS === "1",
    mcpToolInventory,
    ...authorities,
    resourceRoots:
      process.env.CONDUCTOR_RESOURCE_ROOTS?.split(delimiter).filter(Boolean),
  });
}

export function configuredTurnSpend(
  policy: ReturnType<typeof openSentinelPolicy>,
  route: "local" | "project" | "chat" | "local-chat" | "unsupported",
  provider?: string,
): ConversationTurnSpendOptions | undefined {
  const estimate = process.env.CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE;
  const estimateSource = process.env.CONDUCTOR_SENTINEL_TURN_ESTIMATE_SOURCE;
  const costAmount = process.env.CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE;
  const costCurrency = process.env.CONDUCTOR_SENTINEL_TURN_COST_CURRENCY;
  const costConfigured = costAmount !== undefined || costCurrency !== undefined;
  const cost = costConfigured
    ? usageEstimateSchema.safeParse({
        cost: { amount: costAmount, currency: costCurrency },
      })
    : undefined;
  if (cost && !cost.success)
    throw new ConversationError(
      "configuration",
      "Configure a positive turn cost estimate and its project currency.",
    );
  const meterActor = process.env.CONDUCTOR_SENTINEL_TURN_METER_ACTOR;
  const meterToken = process.env.CONDUCTOR_SENTINEL_TURN_METER_TOKEN;
  const requirePayer =
    process.env.CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED === "1";
  if (
    estimateSource !== undefined &&
    (!requirePayer ||
      !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u.test(estimateSource))
  )
    throw new ConversationError(
      "configuration",
      "Configure a valid turn estimate source and require an enrolled payer.",
    );
  if (
    route === "chat" ||
    route === "local-chat" ||
    estimate !== undefined ||
    costConfigured ||
    meterActor !== undefined ||
    meterToken !== undefined ||
    requirePayer
  ) {
    if (
      route === "unsupported" ||
      !policy?.enforcementIdentity ||
      !estimate ||
      !/^[1-9][0-9]*$/u.test(estimate) ||
      !Number.isSafeInteger(Number(estimate)) ||
      !meterActor ||
      !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u.test(meterActor) ||
      !meterToken ||
      !/^[!-~]+$/u.test(meterToken)
    )
      throw new ConversationError(
        "configuration",
        "Configure an eligible managed owner, Sentinel enforcement, and a project turn meter credential. Payer enrollment requires a managed owner.",
      );
    return {
      policy,
      estimateTokens: Number(estimate),
      ...(route === "local-chat" &&
        (provider === "claude" || provider === "copilot") && {
          sdkChat: provider,
        }),
      estimateSource,
      estimateCost: cost?.data.cost,
      meterActor,
      meterToken,
      requirePayer,
    };
  }
}
