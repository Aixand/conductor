import { createHash } from "node:crypto";
import { readFile, stat } from "node:fs/promises";
import { isAbsolute } from "node:path";
import type {
  GovernedOperation,
  OperationPolicy,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { ConversationError, hash } from "./scope.js";

const identifier = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u);
const destination = z.strictObject({
  ownerRoute: identifier,
  provider: identifier,
  environmentId: identifier,
  device: z.strictObject({ id: identifier, instance: identifier }).optional(),
  native: z
    .strictObject({
      profile: identifier,
      runtime: z.enum(["direct", "undercurrent", "codex-live"]),
    })
    .optional(),
});
const configuration = z.strictObject({
  workspaces: z
    .array(
      z.strictObject({
        projectId: identifier,
        workingDirectory: z.string().regex(/^[0-9a-f]{64}$/u),
        classification: z.string().regex(/^[a-z][a-z0-9_-]{0,63}$/u),
        destinations: z.array(destination).max(1000),
      }),
    )
    .max(1000),
});

const deliveries = new Set([
  "conversation.start",
  "conversation.native_start",
  "conversation.send",
  "conversation.queue",
  "conversation.command",
  "conversation.queue_edit",
  "conversation.queue_dispatch",
  "conversation.steer",
  "conversation.answer",
  "conversation.fork",
  "conversation.resume",
  "conversation.configure",
  "conversation.native_input",
  "delegation.assign",
  "delegation.reassign",
  "delegation.peer_message",
  "delegation.notify_parent",
]);

export function requiresDataRoute(operation: string) {
  return (
    process.env.CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE !== undefined &&
    deliveries.has(operation)
  );
}

function denied(): never {
  throw new ConversationError(
    "data_classification_denied",
    "The workspace has no unique grant for this conversation destination.",
  );
}

async function loadConfiguration(file: string) {
  try {
    if (!isAbsolute(file)) return denied();
    const metadata = await stat(file);
    if (!metadata.isFile() || metadata.size > 1024 * 1024) return denied();
    const bytes = await readFile(file);
    if (bytes.length > 1024 * 1024) return denied();
    const settings = configuration.parse(
      JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)),
    );
    return {
      ...settings,
      fileDigest: createHash("sha256").update(bytes).digest("hex"),
    };
  } catch {
    throw new ConversationError(
      "configuration",
      "Provide a valid absolute conversation data route file.",
    );
  }
}

export async function bindConversationData(
  operation: Pick<
    GovernedOperation,
    "operation" | "route" | "context" | "intentDigest"
  >,
  policy: OperationPolicy,
  retained?: { provider: string; environmentId: string; cwd: string },
  sources?: { parent: string | null; predecessor: string | null },
) {
  const file = process.env.CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE;
  if (file === undefined || !requiresDataRoute(operation.operation)) return;
  const project = policy.enforcementProject;
  if (!policy.enforcementIdentity || !project)
    throw new ConversationError(
      "policy_unavailable",
      "Conversation data routes require enforcing Sentinel policy.",
    );
  const context = operation.context ?? {};
  if (retained) {
    for (const [name, value] of Object.entries({
      provider: retained.provider,
      environment_id: retained.environmentId,
      working_directory: hash(retained.cwd),
    })) {
      if (context[name] != null && context[name] !== value) denied();
      context[name] = value;
    }
  }
  const {
    provider,
    environment_id,
    working_directory,
    device_id,
    device_instance_id,
  } = context;
  const paired = device_id !== undefined;
  if (
    paired !== (device_instance_id !== undefined) ||
    paired !==
      (context.source === "suite_chat_paired" ||
        context.source === "suite_connect_project")
  )
    denied();
  const followup =
    operation.operation === "delegation.peer_message" ||
    operation.operation === "delegation.notify_parent" ||
    context.followup_kind === "supervision" ||
    (operation.operation === "conversation.queue_dispatch" &&
      (context.followup_kind === "peer_message" ||
        context.followup_kind === "parent_notification"));
  const sender = followup ? context.followup_sender_directory : undefined;
  if (
    followup &&
    (typeof sender !== "string" || !/^[0-9a-f]{64}$/u.test(sender))
  )
    denied();
  const route = operation.route;
  const native = route === "manager-native-cli";
  if (
    native !== (context.source === "manager_cli") ||
    (native &&
      (typeof context.profile !== "string" ||
        typeof context.runtime !== "string"))
  )
    denied();
  const profile = native ? context.profile : undefined;
  const runtime = native ? context.runtime : undefined;
  const resolve = async () => {
    const { workspaces, fileDigest } = await loadConfiguration(file);
    // A replacement may carry data from both its parent and its predecessor.
    // Each workspace must independently grant this exact destination.
    const directories = new Set([
      working_directory,
      ...(sender ? [sender] : []),
      ...(sources ? Object.values(sources).filter(Boolean) : []),
    ]);
    let classification: string | undefined;
    for (const directory of directories) {
      const matches = workspaces.filter(
        (row) =>
          row.projectId === project && row.workingDirectory === directory,
      );
      const source = matches[0];
      if (
        matches.length !== 1 ||
        !source ||
        (classification && classification !== source.classification)
      )
        return denied();
      classification = source.classification;
      const grants = source.destinations.filter(
        (row) =>
          row.ownerRoute === route &&
          row.provider === provider &&
          row.environmentId === environment_id &&
          row.native?.profile === profile &&
          row.native?.runtime === runtime &&
          row.device?.id === device_id &&
          row.device?.instance === device_instance_id,
      );
      if (grants.length !== 1) return denied();
    }
    if (!classification) return denied();
    return { classification, fileDigest };
  };
  const { classification, fileDigest } = await resolve();
  const digest = hash([
    classification,
    project,
    route,
    working_directory,
    provider,
    environment_id,
    device_id ?? null,
    device_instance_id ?? null,
    ...(native ? [profile, runtime] : []),
    ...(sources ? [sources.parent, sources.predecessor] : []),
    ...(sender ? [sender] : []),
  ]);
  operation.context = {
    ...context,
    conversation_data: {
      classification,
      runtime: paired ? "paired" : "local",
      destination_digest: digest,
      ...(sources && { sources }),
      ...(sender && { sender_directory: sender }),
    },
  };
  operation.intentDigest = hash([operation.intentDigest, digest]);
  const verify = async (decisionId: string | undefined) => {
    const current = await resolve();
    if (
      !decisionId ||
      process.env.CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE !== file ||
      current.classification !== classification ||
      (native && fileDigest !== current.fileDigest)
    )
      denied();
  };
  return Object.assign(verify, { fileDigest });
}
