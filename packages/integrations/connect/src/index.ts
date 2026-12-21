import { createHash, randomUUID } from "node:crypto";
import { Socket } from "node:net";
import {
  type BackgroundDescendant,
  type BackgroundStopTarget,
  backgroundStopTarget,
  type ConversationControl,
  type ConversationOwner,
  delegatedProviderStartRoute,
  type JsonValue,
  ManagerHostError,
  type OwnerReceipt,
  type Provider,
} from "@conductor/manager-suite";
import { z } from "zod";

const routeSchema = z
  .strictObject({
    deviceId: z.uuid(),
    deviceInstanceId: z.uuid(),
    profile: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/),
    environmentId: z.string().min(1).max(256),
    cwd: z.string().min(1).max(4096),
    provider: z.literal("opencode").optional(),
    model: z
      .string()
      .regex(/^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$/u)
      .optional(),
  })
  .refine((route) => Boolean(route.provider) === Boolean(route.model));
const replySchema = z.union([
  z.strictObject({ result: z.json() }),
  z.strictObject({
    error: z.object({
      code: z.string(),
      message: z.string(),
      uncertain: z.boolean(),
    }),
  }),
]);
const stateSchema = z.object({
  id: z.uuid(),
  status: z.string(),
  environmentId: z.string(),
  sessionRef: z
    .object({ session_id: z.string().min(1) })
    .nullable()
    .optional(),
});
const projectReference = z.object({
  session_id: z.string().min(1),
  adapter_id: z.enum(["native-codex", "opencode-native"]),
  native_session_id: z.string().nullish(),
  cwd: z.string(),
});
const projectState = stateSchema.extend({
  cwd: z.string(),
  permissionMode: z.enum(["read-only", "deny"]),
  profileSelection: z.strictObject({
    mode: z.literal("specific"),
    profile: z.string(),
  }),
  sessionRef: projectReference.nullish(),
});
const projectStartup = projectState.extend({
  provider: z.enum(["codex", "opencode"]).optional(),
  model: z.string().nullish(),
  projectStart: z.literal(true),
  providerStart: z.literal(true),
  startupFailure: z
    .object({
      code: z.string(),
      message: z.string(),
      provider_start: z.literal("unsubmitted"),
    })
    .optional(),
});
type ReviewedLaunch = {
  permissionMode?: string;
  maxBackgroundAgents?: number;
  projectResourceSnapshot?: string;
};
const pinnedProject = projectState.extend({
  requireCodexAccess: z.literal("read-only").optional(),
  maxBackgroundAgents: z.int().min(0).max(200).optional(),
  sessionRef: projectReference
    .extend({ native_session_id: z.string().min(1) })
    .nullish(),
});
const startupPrefix = "connect-create:";
function projectSession(operationId: string) {
  if (!operationId.startsWith(startupPrefix))
    throw new ManagerHostError(
      "conflict",
      "Use the original paired project startup.",
    );
  return z.uuid().parse(operationId.slice(startupPrefix.length));
}
const sdkReceipt = z.object({
  operation_id: z.string(),
  status: z.enum([
    "accepted",
    "completed",
    "failed",
    "unsupported",
    "uncertain",
  ]),
  result: z.json().optional(),
  error: z
    .object({ code: z.string(), message: z.string() })
    .nullable()
    .optional(),
});
const maxReply = 1024 * 1024;
const remotePrefixes = {
  send: "suite-send",
  close: "suite-close",
  "background-stop": "suite-project-stop",
  interrupt: "suite-cancel",
  steer: "suite-steer",
  answer: "suite-answer",
};

export type ConnectRpc = (
  session: string,
  method: string,
  args: Record<string, unknown>,
  mutation?: boolean,
) => Promise<JsonValue>;

// The inherited descriptor belongs to Suite's scoped Connect relay. Only
// Connect sees the pairing credentials, peer address, and HTTP transport.
export function connectRelay(fd: number): ConnectRpc {
  let used = false;
  return (session, method, args, mutation = false) => {
    if (used)
      throw new ManagerHostError(
        "unavailable",
        "Open a fresh Suite Connect request.",
      );
    used = true;
    return new Promise((resolve, reject) => {
      const socket = new Socket({ fd, readable: true, writable: true });
      let size = 0;
      const chunks: Buffer[] = [];
      const interrupted = () => {
        socket.destroy();
        reject(
          new ManagerHostError(
            "host_unavailable",
            "The paired route could not confirm the reply.",
            mutation,
          ),
        );
      };
      socket.setTimeout(65_000, interrupted);
      socket.once("error", interrupted);
      socket.once("end", interrupted);
      socket.on("data", (buffer: Buffer) => {
        size += buffer.length;
        if (size > maxReply) return interrupted();
        chunks.push(buffer);
        if (!buffer.includes(10)) return;
        try {
          const reply = replySchema.parse(
            JSON.parse(Buffer.concat(chunks, size).toString("utf8")),
          );
          socket.destroy();
          if ("error" in reply) {
            reject(
              new ManagerHostError(
                reply.error.code === "connection_lost"
                  ? "host_unavailable"
                  : reply.error.code,
                reply.error.message,
                reply.error.uncertain,
              ),
            );
          } else {
            resolve(reply.result);
          }
        } catch {
          interrupted();
        }
      });
      socket.end(`${JSON.stringify({ session, method, args })}\n`);
    });
  };
}

export class ConnectConversationOwner implements ConversationOwner {
  readonly routeId: string;
  private readonly route: z.infer<typeof routeSchema>;

  readonly prepareConversationStartRoute?: ConversationOwner["prepareConversationStartRoute"];
  readonly inspectConversationMcpTurnInventory?: ConversationOwner["inspectConversationMcpTurnInventory"];
  readonly inspectConversationTurnModel?: ConversationOwner["inspectConversationTurnModel"];
  readonly inspectConversationLaunchQuota?: ConversationOwner["inspectConversationLaunchQuota"];
  readonly inspectConversationTurnQuota?: ConversationOwner["inspectConversationTurnQuota"];

  constructor(
    route: unknown,
    private readonly rpc: ConnectRpc,
    private readonly inventory = false,
    private readonly quota = false,
    providerStarts = false,
    private readonly metered = false,
  ) {
    this.route = routeSchema.parse(route);
    if (this.route.provider && (!quota || !providerStarts || metered))
      throw new ManagerHostError(
        "configuration",
        "Paired OpenCode projects require Sentinel enforcement, quota checks and an unmetered project route.",
      );
    if (providerStarts)
      this.prepareConversationStartRoute = async (input) => {
        if (
          input.provider !== (this.route.provider ?? "codex") ||
          input.environmentId !== this.route.environmentId ||
          input.cwd !== this.route.cwd ||
          input.model !== this.route.model ||
          input.ownerContext ||
          input.delegated ||
          input.projectId ||
          input.codexServerMode === "shared"
        )
          return this.unsupported();
        return delegatedProviderStartRoute.parse(
          await rpc(
            projectSession(input.operationId),
            "prepare_project_start",
            { maxAgeSeconds: input.maxAge },
          ),
        );
      };
    if (inventory)
      this.inspectConversationMcpTurnInventory = (id) =>
        rpc(id, "inspect_mcp_turn_inventory", {});
    if (inventory || quota || metered)
      this.inspectConversationTurnModel = (id) =>
        rpc(id, "inspect_turn_model", {});
    if (quota) {
      this.inspectConversationLaunchQuota = ({
        provider,
        environmentId,
        cwd,
        model,
        maxAge,
      }) => {
        if (
          provider !== "codex" ||
          this.route.provider ||
          model ||
          environmentId !== this.route.environmentId ||
          cwd !== this.route.cwd
        )
          return this.unsupported();
        return rpc(randomUUID(), "inspect_project_launch_quota", {
          maxAgeSeconds: maxAge,
        });
      };
      this.inspectConversationTurnQuota = (id, maxAgeSeconds) =>
        rpc(id, "inspect_turn_quota", { maxAgeSeconds });
    }
    this.routeId = `connect:${createHash("sha256").update(JSON.stringify(this.route)).digest("hex")}`;
  }

  // The OpenCode payer fingerprint is local to the SDK store for this
  // companion session. Observe the exact session we will later dispatch.
  projectQuotaOwner(
    operationId: string,
  ): Pick<ConversationOwner, "inspectConversationLaunchQuota"> {
    return {
      inspectConversationLaunchQuota: ({
        provider,
        environmentId,
        cwd,
        model,
        maxAge,
      }) => {
        if (
          provider !== "opencode" ||
          this.route.provider !== provider ||
          model !== this.route.model ||
          environmentId !== this.route.environmentId ||
          cwd !== this.route.cwd
        )
          return this.unsupported();
        return this.rpc(
          projectSession(operationId),
          "inspect_project_launch_quota",
          { maxAgeSeconds: maxAge },
        );
      },
    };
  }

  providerOperationId(digest: string) {
    // A name-derived UUIDv8 keeps the companion session stable before the journal is written.
    const bytes = Buffer.from(digest.slice(0, 32), "hex");
    bytes[6] = (bytes.readUInt8(6) & 15) | 128;
    bytes[8] = (bytes.readUInt8(8) & 63) | 128;
    const uuid = bytes
      .toString("hex")
      .replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, "$1-$2-$3-$4-$5");
    return startupPrefix + uuid;
  }

  inspectProjectResources(projectResources: unknown) {
    if (!this.prepareConversationStartRoute) return this.unsupported();
    return this.rpc(randomUUID(), "inspect_project_resources", {
      projectResources,
    });
  }

  get projectTarget() {
    return { ...this.route };
  }

  async listTargets(provider: Provider) {
    return {
      agents:
        provider === (this.route.provider ?? "codex")
          ? [
              {
                provider,
                environment_id: this.route.environmentId,
                profile: this.route.profile,
                device_id: this.route.deviceId,
                instance_id: this.route.deviceInstanceId,
              },
            ]
          : [],
    };
  }

  async start(
    input: Parameters<ConversationOwner["start"]>[0],
  ): Promise<OwnerReceipt> {
    if (
      input.provider !== (this.route.provider ?? "codex") ||
      input.environmentId !== this.route.environmentId
    ) {
      throw new ManagerHostError(
        "unsupported",
        "Select the configured remote project environment.",
      );
    }
    if (
      input.model !== this.route.model ||
      (this.route.provider &&
        (input.maxBackgroundAgents !== undefined ||
          input.permissionMode ||
          input.codexServerMode === "shared")) ||
      input.resources ||
      (input.permissionMode && input.permissionMode !== "read-only")
    ) {
      return this.unsupported();
    }
    const access = {
      ...(input.expectedResourceSnapshot && {
        expectedResourceSnapshot: input.expectedResourceSnapshot,
      }),
      ...(input.permissionMode && { requireCodexAccess: input.permissionMode }),
      ...(input.maxBackgroundAgents !== undefined && {
        maxBackgroundAgents: input.maxBackgroundAgents,
      }),
    };
    // Even without a rolling window, OpenCode needs a companion-issued
    // proof bound to the selected key before it can create a session.
    if (this.route.provider && !input.expectedStartRoute) {
      if (!this.prepareConversationStartRoute || !input.expectedQuota)
        return this.unsupported();
      const operationId = input.operationId;
      const proof = await this.prepareConversationStartRoute({
        provider: "opencode",
        environmentId: input.environmentId,
        cwd: this.route.cwd,
        operationId,
        model: this.route.model,
        maxAge: input.expectedQuota.max_age_seconds,
      });
      if (
        proof.quota_evidence.fingerprint !== input.expectedQuota.fingerprint ||
        proof.quota_evidence.max_age_seconds !==
          input.expectedQuota.max_age_seconds
      )
        throw new ManagerHostError(
          "quota_evidence_changed",
          "The paired project launch quota changed.",
        );
      input = {
        ...input,
        cwd: this.route.cwd,
        expectedStartRoute: proof,
        expectedQuota: undefined,
      };
    }
    if (input.expectedStartRoute) {
      const proof = input.expectedStartRoute;
      if (
        !this.prepareConversationStartRoute ||
        proof.operation_id !== input.operationId ||
        proof.environment_id !== this.route.environmentId ||
        proof.cwd !== this.route.cwd ||
        input.cwd !== proof.cwd ||
        proof.codex_server_mode !== "separate" ||
        proof.provider !== input.provider ||
        proof.model !== this.route.model ||
        proof.project_id ||
        input.expectedQuota
      )
        return this.unsupported();
      return this.readProjectStart(
        input.operationId,
        await this.rpc(
          projectSession(input.operationId),
          "dispatch_project_start",
          { expectedStartRoute: proof, ...access },
          true,
        ),
        input,
      );
    }
    return this.readStart(
      input.operationId,
      await this.rpc(
        input.operationId,
        "create",
        {
          cwd: this.route.cwd,
          profile: this.route.profile,
          expectedEnvironmentId: this.route.environmentId,
          permissionMode: "read-only",
          ...access,
          ...(input.expectedQuota && { expectedQuota: input.expectedQuota }),
        },
        true,
      ),
      input,
    );
  }

  inspectTurnSpendBinding(conversationId: string) {
    if (!this.metered) return this.unsupported();
    return this.rpc(conversationId, "inspect_project_turn_spend", {});
  }

  continuationUsage(conversationId: string, turnId: string, baseline: string) {
    if (!this.metered) return this.unsupported();
    return this.rpc(conversationId, "inspect_project_successor", {
      turnId,
      baseline,
    });
  }

  async inspectTurnSpendReceipt(
    conversationId: string,
    operationId: string,
    queued = false,
    steering = false,
  ) {
    if (!this.metered || !/^turn-[0-9a-f]{64}$/u.test(operationId))
      return this.unsupported();
    const child = queued
      ? operationId
      : `${steering ? "suite-steer" : "suite-send"}:${operationId}`;
    const evidence = z
      .strictObject({
        receipt: z.json(),
        turnResult: z.json().optional(),
        delivery: z.json().optional(),
      })
      .parse(
        await this.rpc(conversationId, "inspect_project_turn_usage", {
          operationId: child,
        }),
      );
    return {
      operation: {
        ...this.readMutation(operationId, child, evidence.receipt),
        tool: queued
          ? "dispatch_conversation_queue"
          : steering
            ? "steer_conversation"
            : "send_conversation_message",
        target_id: conversationId,
      },
      turnResult: evidence.turnResult,
      delivery: evidence.delivery,
    };
  }

  async send(input: Parameters<ConversationOwner["send"]>[0]) {
    if (
      this.route.provider &&
      (!input.expectedQuota || input.expectedModel !== this.route.model)
    )
      return this.unsupported();
    if (this.inventory && !input.expectedMcpInventory)
      throw new ManagerHostError(
        "mcp_inventory_unavailable",
        "Review the paired project tool inventory before sending.",
      );
    if (
      this.metered !== Boolean(input.expectedNativeThread) ||
      (input.expectedTurnPayer && !this.metered) ||
      input.expectedDelegatedSpend
    )
      return this.unsupported();
    if (
      input.requestWait ||
      input.expectedMcpInventory ||
      input.expectedQuota ||
      input.expectedNativeThread
    )
      return this.change(
        input.conversationId,
        "dispatch_send",
        "send",
        input.operationId,
        {
          text: input.text,
          expectedNativeThread: input.expectedNativeThread,
          ...(input.expectedTurnPayer && {
            projectPayer: input.expectedTurnPayer,
          }),
          expectedMcpInventory: input.expectedMcpInventory,
          requestWait: input.requestWait,
          expectedModel: input.expectedModel,
          expectedQuota: input.expectedQuota,
        },
      );
    return this.change(
      input.conversationId,
      "send",
      "send",
      input.operationId,
      { text: input.text },
    );
  }

  async lookup(
    operationId: string,
    operation?: {
      kind: string;
      conversationId: string | null;
      launch?: ReviewedLaunch | null;
      policyDecisionId?: string | null;
      operationId?: string;
      scope?: string;
    },
  ) {
    if (operation?.kind === "start") {
      if (operationId.startsWith(startupPrefix)) {
        return {
          operation: this.readProjectStart(
            operationId,
            await this.rpc(
              projectSession(operationId),
              "inspect_project_start",
              {},
            ),
            operation.launch,
          ),
        };
      }
      if (this.route.provider) return this.unsupported();
      return {
        operation: this.readStart(
          operationId,
          await this.rpc(operationId, "state", {}),
          operation.launch,
        ),
      };
    }
    if (operation?.kind === "queue" || operation?.kind === "queue-dispatch") {
      if (!this.projectQueue || !operation.conversationId)
        return this.unsupported();
      const evidence = z
        .object({
          method: z.literal(
            operation.kind === "queue" ? "queue_message" : "dispatch_queue",
          ),
          receipt: z.json(),
        })
        .safeParse(
          await this.rpc(operation.conversationId, "inspect_queue_operation", {
            operationId,
          }),
        );
      if (!evidence.success)
        throw new ManagerHostError(
          "receipt_mismatch",
          "The paired queue operation changed.",
          true,
        );
      return {
        operation: this.readMutation(
          operationId,
          operationId,
          evidence.data.receipt,
        ),
      };
    }
    const prefix =
      remotePrefixes[operation?.kind as keyof typeof remotePrefixes];
    if (!operation?.conversationId || !prefix)
      throw new ManagerHostError("not_found", "No paired operation binding.");
    const evidence = await this.rpc(operation.conversationId, "operation", {
      operationId: `${prefix}:${operationId}`,
    });
    if (operation.kind === "background-stop")
      return {
        operation: this.backgroundReceipt(
          operation.conversationId,
          operationId,
          operation.policyDecisionId,
          evidence,
          undefined,
          operation,
        ),
      };
    return {
      operation: this.readMutation(
        operationId,
        `${prefix}:${operationId}`,
        evidence,
      ),
    };
  }

  // Recovery can verify the saved revision even when the process is gone.
  backgroundStopKey(
    scope: string,
    key: string,
    conversation: string,
    process: string,
    binding: string,
    revision: string,
  ) {
    return createHash("sha256")
      .update(
        JSON.stringify([
          "project-background-stop",
          this.routeId,
          scope,
          key,
          conversation,
          process,
          binding,
          revision,
        ]),
      )
      .digest("hex");
  }

  async inspectBackgroundStopTarget(conversationId: string, processId: string) {
    return backgroundStopTarget.parse(
      await this.rpc(conversationId, "inspect_project_background_stop", {
        processId,
      }),
    );
  }

  async stopBackgroundProcess(
    conversationId: string,
    processId: string,
    operationId: string,
    expected: BackgroundStopTarget,
    policyDecisionId?: string,
  ) {
    if (
      !policyDecisionId ||
      expected.process_id !== processId ||
      expected.conversation_id !== conversationId
    )
      return this.unsupported();
    const receipt = await this.rpc(
      conversationId,
      "dispatch_project_background_stop",
      {
        processId,
        operationId: `suite-project-stop:${operationId}`,
        expectedRevision: expected.process_revision,
        expectedBinding: expected.conversation_reference_digest,
        policyDecisionId,
      },
      true,
    );
    return this.backgroundReceipt(
      conversationId,
      operationId,
      policyDecisionId,
      receipt,
      expected,
    );
  }

  private backgroundReceipt(
    conversationId: string,
    operationId: string,
    decision: string | null | undefined,
    raw: JsonValue,
    expected?: BackgroundStopTarget,
    recovery?: { scope?: string; operationId?: string },
  ): OwnerReceipt {
    const child = `suite-project-stop:${operationId}`;
    const result = z
      .strictObject({
        conversation_id: z.literal(conversationId),
        operation_id: z.literal(child),
        policy_decision_id: z.uuid(),
        binding: backgroundStopTarget.shape.conversation_reference_digest,
        revision: backgroundStopTarget.shape.process_revision,
        process_id: backgroundStopTarget.shape.process_id,
        status: z.enum(["completed", "failed", "unsupported", "uncertain"]),
        terminated: z.boolean(),
      })
      .safeParse(raw);
    if (
      !result.success ||
      result.data.policy_decision_id !== decision ||
      result.data.terminated !== (result.data.status === "completed") ||
      (recovery &&
        (!recovery.scope ||
          !recovery.operationId ||
          operationId !==
            this.backgroundStopKey(
              recovery.scope,
              recovery.operationId,
              conversationId,
              result.data.process_id,
              result.data.binding,
              result.data.revision,
            ))) ||
      (expected &&
        (result.data.binding !== expected.conversation_reference_digest ||
          result.data.revision !== expected.process_revision ||
          result.data.process_id !== expected.process_id))
    )
      throw new ManagerHostError(
        "receipt_mismatch",
        "The paired stop receipt does not match this decision.",
        true,
      );
    const { status, terminated } = result.data;
    return {
      operation_id: operationId,
      child_operation_id: child,
      tool: "stop_conversation_background_process",
      target_id: conversationId,
      status,
      result: { operation_id: child, status, result: { terminated } },
    };
  }

  inspectBackground(conversationId: string, descendant?: BackgroundDescendant) {
    if (!descendant)
      return this.rpc(conversationId, "inspect_project_background", {});
    return this.rpc(
      conversationId,
      `read_project_background_${descendant.kind}`,
      {
        [`${descendant.kind}Id`]: descendant.id,
      },
    );
  }

  inspect(conversationId: string) {
    return this.rpc(conversationId, "chat_state", {});
  }

  events(conversationId: string, afterSequence: number) {
    return this.rpc(conversationId, "events", { after: afterSequence });
  }

  history(
    conversationId: string,
    cursor: number,
    limit: number,
    supervisionEvents = false,
  ) {
    return this.rpc(conversationId, "history_page", {
      cursor,
      limit: Math.min(limit, 64),
      ...(supervisionEvents ? { supervisionEvents: true } : {}),
    });
  }

  result(conversationId: string, turnId: string) {
    return this.rpc(conversationId, "turn_result", { turnId });
  }

  get requiresThreadUnload() {
    return this.route.provider !== "opencode";
  }

  private get projectQueue() {
    return this.quota;
  }

  async capabilities(conversationId: string) {
    const raw = await this.rpc(conversationId, "capabilities", {});
    const {
      operations,
      project_queue_version: queueVersion,
      project_quota_queue_version: quotaQueueVersion,
      project_close_version: closeVersion,
      project_interrupt_version: interruptVersion,
      project_steering_version: steeringVersion,
      project_guidance_version: guidanceVersion,
      ...other
    } = z
      .object({ operations: z.record(z.string(), z.json()) })
      .passthrough()
      .parse(raw);
    const unavailable = {
      supported: false,
      reason: "The paired Connect route does not expose this action.",
    };
    const queue =
      this.projectQueue &&
      (this.metered || this.route.provider === "opencode"
        ? queueVersion
        : quotaQueueVersion) === 1;
    const steer =
      this.metered &&
      steeringVersion === 1 &&
      z.object({ supported: z.literal(true) }).safeParse(operations.steer)
        .success;
    const guidance =
      queue && steer && guidanceVersion === 1 && !this.route.provider;
    const close =
      closeVersion === (this.requiresThreadUnload ? 2 : 1) &&
      z
        .object({
          supported: z.literal(true),
          ...(this.requiresThreadUnload && {
            thread_unload_version: z.literal(1),
          }),
        })
        .safeParse(operations.close_session).success;
    const interrupt =
      interruptVersion === 1 &&
      z.object({ supported: z.literal(true) }).safeParse(operations.cancel)
        .success;
    return z.json().parse({
      ...other,
      ...(queue && { project_queue_version: 1 }),
      ...(close && { project_close_version: closeVersion }),
      ...(interrupt && { project_interrupt_version: interruptVersion }),
      ...(steer && { project_steering_version: steeringVersion }),
      ...(guidance && { project_guidance_version: 1 }),
      queue_modes: queue
        ? {
            after_turn: { supported: true },
            ...(guidance && {
              next_tool_completion: { supported: true, admission_version: 1 },
            }),
          }
        : {},
      operations: {
        ...operations,
        restore_session: unavailable,
        ...(!interrupt && { cancel: unavailable }),
        ...(!steer && { steer: unavailable }),
        ...(!close && { close_session: unavailable }),
        fork: unavailable,
        queue_update: queue
          ? { supported: true, scope: "session", actions: ["enqueue"] }
          : unavailable,
      },
    });
  }

  async inspectQueueAdmission(conversationId: string, queueId: string) {
    if (!this.projectQueue) return this.unsupported();
    return this.rpc(conversationId, "inspect_queue_admission", { queueId });
  }

  async dispatchQueue(
    input: Parameters<NonNullable<ConversationOwner["dispatchQueue"]>>[0],
  ) {
    const guidance = input.toolCompletion;
    if (
      !this.projectQueue ||
      !input.expectedQuota ||
      (this.route.provider && input.expectedModel !== this.route.model) ||
      (guidance
        ? !this.metered ||
          this.route.provider ||
          !input.expectedModel ||
          !input.expectedSteering ||
          input.expectedSteering.turn_id !== guidance.turn_id ||
          input.expectedSteering.tools_digest !== guidance.tools_digest ||
          input.expectedMcpInventory ||
          input.requestWait
        : input.expectedSteering ||
          (this.inventory && !input.expectedMcpInventory)) ||
      input.expectedMcpSnapshot ||
      input.followupSource ||
      this.metered !== Boolean(input.expectedNativeThread) ||
      (input.expectedTurnPayer && !this.metered) ||
      input.expectedDelegatedSpend
    )
      return this.unsupported();
    const { conversationId, operationId } = input;
    return this.readMutation(
      operationId,
      operationId,
      await this.rpc(
        conversationId,
        "dispatch_queue",
        {
          operationId,
          queueId: input.queueId,
          expectedRevision: input.expectedRevision,
          expectedNativeThread: input.expectedNativeThread,
          ...(input.expectedTurnPayer && {
            projectPayer: input.expectedTurnPayer,
          }),
          admissionScope: input.admissionScope,
          ...(guidance && {
            toolCompletion: guidance,
            projectSteering: input.expectedSteering,
          }),
          expectedModel: input.expectedModel,
          expectedQuota: input.expectedQuota,
          expectedMcpInventory: input.expectedMcpInventory,
          requestWait: input.requestWait,
          policyDecisionId: input.policyDecisionId,
        },
        true,
      ),
    );
  }

  async delivery() {
    return this.unsupported();
  }

  inspectConversationResponse(
    conversationId: string,
    requestId: string,
    response: Record<string, JsonValue>,
  ) {
    return this.rpc(conversationId, "inspect_response", {
      requestId,
      response,
    });
  }

  async control(
    conversationId: string,
    operationId: string,
    command: ConversationControl,
  ) {
    if (command.action === "queue") {
      if (
        !this.projectQueue ||
        (command.mode === "next_tool_completion"
          ? !this.metered || this.route.provider || command.requiredTurnEvidence
          : this.inventory &&
            command.requiredTurnEvidence !== "mcp_inventory_and_quota") ||
        !command.admissionScope ||
        (command.queuePolicy && !command.queuePolicy.require_quota)
      )
        return this.unsupported();
      const { action: _, ...args } = command;
      // Connect queues use the SDK's UUID itself as both operation and queue ID.
      return this.readMutation(
        operationId,
        operationId,
        await this.rpc(
          conversationId,
          "queue_message",
          { ...args, operationId },
          true,
        ),
      );
    }
    if (command.action === "steer") {
      if (
        !this.metered ||
        !command.expectedNativeThread ||
        !command.expectedSteering ||
        command.expectedSteering.turn_id !== command.turnId ||
        command.expectedDelegatedSpend ||
        !/^turn-[0-9a-f]{64}$/u.test(operationId)
      )
        return this.unsupported();
      return this.change(
        conversationId,
        "dispatch_project_steer",
        command.action,
        operationId,
        {
          text: command.text,
          turnId: command.turnId,
          projectSteering: command.expectedSteering,
          expectedNativeThread: command.expectedNativeThread,
          ...(command.expectedModel && {
            expectedModel: command.expectedModel,
          }),
          ...(command.expectedQuota && {
            expectedQuota: command.expectedQuota,
          }),
          ...(command.expectedTurnPayer && {
            projectPayer: command.expectedTurnPayer,
          }),
        },
      );
    }
    if (command.action === "close") {
      return this.change(
        conversationId,
        "dispatch_project_close",
        command.action,
        operationId,
        {},
      );
    }
    if (command.action === "interrupt") {
      return this.change(
        conversationId,
        "cancel",
        command.action,
        operationId,
        { turnId: command.turnId },
      );
    }
    if (command.action === "answer") {
      return this.change(
        conversationId,
        "respond",
        command.action,
        operationId,
        {
          requestId: command.requestId,
          response: command.response,
          ...(command.expectedResponse && {
            expectedResponse: command.expectedResponse,
          }),
        },
      );
    }
    return this.unsupported();
  }

  async startNative() {
    return this.unsupported();
  }
  async inspectNative() {
    return this.unsupported();
  }
  async nativeOutput() {
    return this.unsupported();
  }
  async stopNative() {
    return this.unsupported();
  }

  private unsupported(): never {
    throw new ManagerHostError(
      "unsupported",
      "The paired Connect route does not expose this action.",
    );
  }

  private verifyResources(
    raw: JsonValue,
    launch?: (ReviewedLaunch & { expectedResourceSnapshot?: string }) | null,
  ): Record<string, string> {
    const expected =
      launch?.projectResourceSnapshot ?? launch?.expectedResourceSnapshot;
    const result = z
      .object({
        projectResourceSnapshot: z
          .string()
          .regex(/^sha256:[a-f0-9]{64}$/u)
          .optional(),
      })
      .safeParse(raw);
    if (!result.success || result.data.projectResourceSnapshot !== expected)
      throw new ManagerHostError(
        "receipt_mismatch",
        "The paired project resource snapshot changed.",
        true,
      );
    return expected ? { resource_snapshot_ref: expected } : {};
  }

  private verifyAccess(raw: JsonValue, launch?: ReviewedLaunch | null) {
    if (!launch?.permissionMode && launch?.maxBackgroundAgents === undefined)
      return;
    const state = pinnedProject.safeParse(raw);
    if (
      !state.success ||
      state.data.permissionMode !== "read-only" ||
      (state.data.sessionRef &&
        state.data.sessionRef.adapter_id !== "native-codex") ||
      state.data.requireCodexAccess !== launch.permissionMode ||
      state.data.maxBackgroundAgents !== launch.maxBackgroundAgents ||
      state.data.profileSelection.profile !== this.route.profile ||
      state.data.cwd !== this.route.cwd ||
      (state.data.status === "ready" &&
        state.data.sessionRef?.cwd !== this.route.cwd)
    )
      throw new ManagerHostError(
        "receipt_mismatch",
        "The companion could not confirm the reviewed Codex settings.",
        true,
      );
  }

  private readProjectStart(
    operationId: string,
    raw: JsonValue,
    launch?: ReviewedLaunch | null,
  ): OwnerReceipt {
    const resources = this.verifyResources(raw, launch);
    this.verifyAccess(raw, launch);
    const session = projectSession(operationId);
    const state = projectStartup.safeParse(raw);
    if (
      !state.success ||
      state.data.id !== session ||
      (state.data.provider ?? "codex") !== (this.route.provider ?? "codex") ||
      (state.data.model ?? undefined) !== this.route.model ||
      state.data.permissionMode !==
        (this.route.provider ? "deny" : "read-only") ||
      (state.data.sessionRef &&
        state.data.sessionRef.adapter_id !==
          (this.route.provider ? "opencode-native" : "native-codex")) ||
      (this.route.provider &&
        state.data.status === "ready" &&
        !state.data.sessionRef?.native_session_id) ||
      state.data.environmentId !== this.route.environmentId ||
      state.data.profileSelection.profile !== this.route.profile ||
      state.data.cwd !== this.route.cwd ||
      (state.data.status === "ready" &&
        state.data.sessionRef?.cwd !== this.route.cwd)
    )
      throw new ManagerHostError(
        "receipt_mismatch",
        "The paired project startup identity changed.",
        true,
      );
    const { status, startupFailure } = state.data;
    if (status === "prepared")
      throw new ManagerHostError(
        "not_found",
        "The paired project startup is still prepared.",
      );
    const receipt = {
      operation_id: operationId,
      child_operation_id: session,
      tool: "start_conversation",
    };
    if (status === "ready")
      return {
        ...receipt,
        status: "completed",
        result: { conversation_id: session, ...resources },
      };
    if (status === "failed" && startupFailure && !state.data.sessionRef)
      return {
        ...receipt,
        status: "failed",
        provider_start: startupFailure.provider_start,
        error: { code: startupFailure.code, message: startupFailure.message },
      };
    return { ...receipt, status: "uncertain" };
  }

  private readStart(
    operationId: string,
    raw: JsonValue,
    launch?: ReviewedLaunch | null,
  ): OwnerReceipt {
    const resources = this.verifyResources(raw, launch);
    this.verifyAccess(raw, launch);
    const state = stateSchema.safeParse(raw);
    if (
      !state.success ||
      state.data.id !== operationId ||
      state.data.environmentId !== this.route.environmentId
    ) {
      throw new ManagerHostError(
        "receipt_mismatch",
        "The companion returned a different launch identity.",
        true,
      );
    }
    const ready = state.data.status === "ready" && !!state.data.sessionRef;
    return {
      operation_id: operationId,
      child_operation_id: `connect-create:${operationId}`,
      status: ready ? "completed" : "uncertain",
      result: ready ? { conversation_id: state.data.id, ...resources } : null,
    };
  }

  private async change(
    conversationId: string,
    method: string,
    kind: keyof typeof remotePrefixes,
    operationId: string,
    args: Record<string, unknown>,
  ) {
    const child = `${remotePrefixes[kind]}:${operationId}`;
    return this.readMutation(
      operationId,
      child,
      await this.rpc(
        conversationId,
        method,
        { ...args, operationId: child },
        true,
      ),
    );
  }

  private readMutation(
    operationId: string,
    child: string,
    raw: JsonValue,
  ): OwnerReceipt {
    const receipt = sdkReceipt.safeParse(raw);
    if (!receipt.success || receipt.data.operation_id !== child) {
      throw new ManagerHostError(
        "receipt_mismatch",
        "The companion did not confirm the exact operation.",
        true,
      );
    }
    return {
      operation_id: operationId,
      child_operation_id: child,
      status:
        receipt.data.status === "accepted" ? "completed" : receipt.data.status,
      result: raw,
      error: receipt.data.error ?? undefined,
    };
  }
}
