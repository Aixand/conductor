import { randomUUID } from "node:crypto";
import { realpath } from "node:fs/promises";
import { isAbsolute, resolve } from "node:path";
import {
  type ConversationOwner,
  ManagerHostError,
  type OwnerReceipt,
} from "@conductor/manager-suite";
import { z } from "zod";
import {
  batchSchema,
  controlSchema,
  id,
  nativeStopSchema,
  provider,
  type ResourceWarning,
  resourceWarning,
  sendConversationSchema,
  startConversationSchema,
  startNativeSchema,
} from "./contracts.js";
import { ConversationJournal, type JournalEntry } from "./journal.js";
import {
  assertWithin,
  ConversationError,
  hash,
  isWithin,
  openWorkspaceScope,
  resolveWorkspaceDirectory,
} from "./scope.js";

export {
  batchSchema,
  controlSchema,
  nativeStopSchema,
  sendConversationSchema,
  startConversationSchema,
  startNativeSchema,
} from "./contracts.js";
export { ConversationError } from "./scope.js";

const launchResult = z.object({
  conversation_id: id,
  resource_snapshot_ref: id.optional(),
  resource_warnings: z.array(resourceWarning).max(33).optional(),
});
const nativeResult = z.object({ execution_id: id });
const sendEvidence = z.union([
  z.object({
    operation_id: id,
    status: z.enum(["accepted", "completed"]),
    result: z.object({ turn_id: id }),
  }),
  z.object({
    operation_id: id,
    status: z.literal("failed"),
    result: z.object({
      turn_id: id,
      status: z.enum(["cancelled", "failed"]),
      turn_result_ref: id,
    }),
  }),
]);
const queueEvidence = z.object({
  operation_id: id,
  status: z.literal("completed"),
  result: z.object({ items: z.array(z.object({ queue_id: id })) }),
});
const controlEvidence = z.object({
  operation_id: id,
  status: z.enum(["accepted", "completed", "failed", "unsupported"]),
  error: z.object({ code: id, message: z.string() }).nullish(),
});
const launchEvidence = z.object({
  operation_id: id,
  status: z.literal("completed"),
  result: z.object({ conversation_ref: z.object({}) }),
});

export type StartConversation = z.infer<typeof startConversationSchema>;
export type SendConversation = z.infer<typeof sendConversationSchema>;

export type ConversationOperation = Pick<
  JournalEntry,
  | "operationId"
  | "kind"
  | "status"
  | "ownerOperationId"
  | "ownerAttemptId"
  | "launch"
  | "conversationId"
  | "parentConversationId"
  | "executionId"
  | "resourceSnapshotRef"
  | "memberOperationIds"
  | "turnId"
  | "error"
> & { queueId?: string; resourceWarnings?: ResourceWarning[] };

type Prepare = Partial<
  Pick<
    JournalEntry,
    "launch" | "conversationId" | "parentConversationId" | "executionId"
  >
> & {
  dispatch(operationId: string): Promise<OwnerReceipt>;
};

function operation(entry: JournalEntry): ConversationOperation {
  const {
    operationId,
    kind,
    status,
    ownerOperationId,
    ownerAttemptId,
    launch,
    conversationId,
    parentConversationId,
    executionId,
    resourceSnapshotRef,
    memberOperationIds,
    turnId,
    error,
  } = entry;
  return {
    operationId,
    kind,
    status,
    ownerOperationId,
    ownerAttemptId,
    launch,
    conversationId,
    parentConversationId,
    executionId,
    resourceSnapshotRef,
    memberOperationIds,
    turnId,
    error,
    ...(entry.resourceWarnings
      ? { resourceWarnings: entry.resourceWarnings }
      : {}),
    ...(kind === "queue" && status === "accepted" && ownerAttemptId
      ? { queueId: ownerAttemptId }
      : {}),
  };
}

export class ConversationService {
  private constructor(
    private readonly journal: ConversationJournal,
    private readonly owner: ConversationOwner,
    private readonly workspace: string,
    private readonly scope: string,
    private readonly resourceRoots: string[],
    private readonly scopedConversationOwner: boolean,
  ) {}

  static async open(options: {
    stateDirectory: string;
    workspace: string;
    owner: ConversationOwner;
    authority?: string;
    resourceRoots?: string[];
    /** The private owner route authorizes every conversation read and mutation. */
    scopedConversationOwner?: boolean;
  }) {
    const { workspace, scope } = await openWorkspaceScope(
      options.workspace,
      options.authority,
    );
    return new ConversationService(
      new ConversationJournal(options.stateDirectory),
      options.owner,
      workspace,
      scope,
      options.resourceRoots ?? [],
      options.scopedConversationOwner === true,
    );
  }

  listTargets(input: z.infer<typeof provider>) {
    return this.owner.listTargets(provider.parse(input));
  }

  get scheduledRoute() {
    return `conversation:${hash([this.scope, this.owner.routeId])}`;
  }

  operationChanges(after: number, limit: number) {
    return this.journal.changes(
      this.scope,
      this.owner.routeId,
      [
        "start",
        "send",
        "resume",
        "fork",
        "close",
        "interrupt",
        "steer",
        "answer",
        "queue",
        "native-start",
        "native-stop",
        "batch",
        "suite-chat",
      ],
      after,
      limit,
    );
  }

  start(
    input: StartConversation,
    ownerContext?: string,
  ): Promise<ConversationOperation> {
    return this.launchConversation(input, undefined, ownerContext);
  }

  startScheduled(input: StartConversation): Promise<ConversationOperation> {
    return this.launchConversation(input, undefined, undefined, true);
  }

  private launchConversation(
    input: StartConversation,
    concurrent?: boolean,
    ownerContext?: string,
    recoverUnsubmitted = false,
  ) {
    const request = startConversationSchema.parse(input);
    const cwd = resolve(this.workspace, request.cwd);
    assertWithin(this.workspace, cwd);
    // Fields are explicit so the same request hashes identically across clients.
    const intent: unknown[] = [
      request.provider,
      request.environmentId,
      cwd,
      request.title,
      request.model,
    ];
    if (request.resources || concurrent)
      intent.push(request.resources, concurrent);
    if (ownerContext !== undefined)
      intent.push({ ownerContext: id.parse(ownerContext) });
    return this.mutate(
      "start",
      request.operationId,
      intent,
      async () => {
        const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
        const resources =
          request.resources && (await this.resolveResources(request.resources));
        return {
          launch: {
            provider: request.provider,
            environmentId: request.environmentId,
            cwd: directory,
          },
          conversationId: null,
          dispatch: (operationId) =>
            this.owner.start({
              ...request,
              operationId,
              cwd: directory,
              resources,
              concurrent,
              ownerContext,
            }),
        };
      },
      recoverUnsubmitted,
    );
  }

  control(input: z.infer<typeof controlSchema>) {
    const { conversationId, operationId, ...command } =
      controlSchema.parse(input);
    return this.mutate(
      command.action,
      operationId,
      [conversationId, command],
      () => {
        this.requireConversation(conversationId);
        return {
          ...(command.action === "fork"
            ? { parentConversationId: conversationId }
            : { conversationId }),
          dispatch: (key) => this.owner.control(conversationId, key, command),
        };
      },
    );
  }

  capabilities(conversationId: string) {
    this.requireConversation(conversationId);
    return this.owner.capabilities(conversationId);
  }

  startNative(input: z.infer<typeof startNativeSchema>) {
    return this.launchNative(input);
  }

  private launchNative(
    input: z.infer<typeof startNativeSchema>,
    concurrent?: boolean,
  ) {
    const { operationId, ...request } = startNativeSchema.parse(input);
    const cwd = resolve(this.workspace, request.cwd);
    assertWithin(this.workspace, cwd);
    return this.mutate(
      "native-start",
      operationId,
      [{ ...request, cwd, concurrent }],
      async () => {
        const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
        return {
          launch: {
            provider: request.provider,
            environmentId: request.environmentId,
            cwd: directory,
          },
          dispatch: (key) =>
            this.owner.startNative({
              ...request,
              operationId: key,
              cwd: directory,
              concurrent,
            }),
        };
      },
    );
  }

  inspectNative(executionId: string) {
    this.requireExecution(executionId);
    return this.owner.inspectNative(executionId);
  }

  nativeOutput(executionId: string, fromOffset = 0) {
    this.requireExecution(executionId);
    return this.owner.nativeOutput(
      executionId,
      z.number().int().nonnegative().parse(fromOffset),
    );
  }

  stopNative(input: z.infer<typeof nativeStopSchema>) {
    const { operationId, executionId } = nativeStopSchema.parse(input);
    return this.mutate("native-stop", operationId, [executionId], () => {
      this.requireExecution(executionId);
      return {
        executionId,
        dispatch: (key) => this.owner.stopNative(executionId, key),
      };
    });
  }

  async startParallel(input: z.input<typeof batchSchema>) {
    const request = batchSchema.parse(input);
    const digest = hash(["batch", request.concurrency, request.launches]);
    const ownerOperationId = randomUUID();
    const { entry } = this.journal.claim({
      kind: "batch",
      operationId: request.operationId,
      scope: this.scope,
      digest,
      routeId: this.owner.routeId,
      ownerOperationId,
      memberOperationIds: request.launches.map(
        (_, index) => `batch-${hash([ownerOperationId, index])}`,
      ),
      status: "pending",
    });
    if (entry.digest !== digest)
      throw new ConversationError(
        "conflict",
        "This operation key already names a different request.",
      );
    this.requireRoute(entry);
    const memberKeys = entry.memberOperationIds;
    if (!memberKeys || memberKeys.length !== request.launches.length) {
      throw new ConversationError(
        "operation_state",
        "The recorded batch is missing its member keys.",
      );
    }

    const members = [];
    // Advance a wave only once its accepted or rejected receipts are confirmed.
    // Concurrent callers therefore share the same bounded set of child keys.
    for (
      let offset = 0;
      offset < request.launches.length;
      offset += request.concurrency
    ) {
      const wave = await Promise.all(
        request.launches
          .slice(offset, offset + request.concurrency)
          .map(async ({ mode, ...launch }, index) => {
            const operationId = memberKeys[offset + index];
            if (!operationId)
              throw new ConversationError(
                "operation_state",
                "The recorded batch member key is missing.",
              );
            const rejectedDigest = hash(["rejected-batch-member", launch]);
            const previous = this.journal.get(this.scope, operationId);
            if (previous?.digest === rejectedDigest) return operation(previous);
            try {
              if (mode === "conversation") {
                return await this.launchConversation(
                  startConversationSchema.parse({ ...launch, operationId }),
                  true,
                );
              }
              return await this.launchNative(
                startNativeSchema.parse({ ...launch, operationId }),
                true,
              );
            } catch (error) {
              const failure =
                error instanceof ConversationError &&
                [
                  "workspace_scope",
                  "resource_scope",
                  "resource_unavailable",
                  "validation",
                ].includes(error.code)
                  ? { code: error.code, message: error.message }
                  : error instanceof Error &&
                      "code" in error &&
                      error.code === "ENOENT"
                    ? {
                        code: "workspace_scope",
                        message: "The launch directory is unavailable.",
                      }
                    : null;
              if (failure) {
                return operation(
                  this.journal.claim({
                    operationId,
                    scope: this.scope,
                    digest: rejectedDigest,
                    kind: mode === "native" ? "native-start" : "start",
                    routeId: this.owner.routeId,
                    ownerOperationId: randomUUID(),
                    status: "failed",
                    error: failure,
                  }).entry,
                );
              }
              throw error;
            }
          }),
      );
      members.push(...wave);
      if (
        wave.some(
          (member) =>
            member.status === "pending" || member.status === "uncertain",
        )
      ) {
        return { batch: operation(entry), members };
      }
    }
    return {
      batch: operation(this.journal.finish(entry, { status: "completed" })),
      members,
    };
  }

  send(input: SendConversation): Promise<ConversationOperation> {
    const request = sendConversationSchema.parse(input);
    return this.mutate(
      "send",
      request.operationId,
      [request.conversationId, request.text],
      () => {
        this.requireConversation(request.conversationId);
        return {
          launch: null,
          conversationId: request.conversationId,
          dispatch: (operationId) =>
            this.owner.send({ ...request, operationId }),
        };
      },
    );
  }

  async inspectOperation(operationId: string): Promise<ConversationOperation> {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    if (
      !entry ||
      entry.kind === "delegate" ||
      entry.kind === "delegate-cancel" ||
      entry.kind === "delegation-group" ||
      entry.kind === "parent-notification" ||
      entry.kind === "peer-message"
    )
      throw new ConversationError(
        "not_found",
        "No operation in this scope has that key.",
      );
    return operation(await this.reconcile(entry));
  }

  listOperations(input: { after?: number; limit?: number } = {}) {
    const { after, limit } = z
      .strictObject({
        after: z.int().nonnegative().default(0),
        limit: z.int().min(1).max(100).default(50),
      })
      .parse(input);
    const page = this.journal.list(
      this.scope,
      this.owner.routeId,
      after,
      limit,
    );
    return {
      nextAfter: page.nextAfter,
      operations: page.records.map(({ entry }) => operation(entry)),
    };
  }

  async inspectScheduledStart(
    operationId: string,
  ): Promise<ConversationOperation | null> {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    if (!entry) return null;
    if (entry.kind !== "start")
      throw new ConversationError(
        "conflict",
        "The operation key belongs to a different operation.",
      );
    const observed = await this.reconcile(entry, true);
    return observed.error?.code === "owner_operation_missing"
      ? null
      : operation(observed);
  }

  inspect(conversationId: string) {
    this.requireConversation(conversationId);
    return this.owner.inspect(conversationId);
  }

  events(conversationId: string, afterSequence = 0) {
    this.requireConversation(conversationId);
    return this.owner.events(
      conversationId,
      z.number().int().nonnegative().parse(afterSequence),
    );
  }

  result(conversationId: string, turnId: string) {
    this.requireConversation(conversationId);
    return this.owner.result(conversationId, id.parse(turnId));
  }

  history(
    conversationId: string,
    cursor = 0,
    limit = 50,
    supervisionEvents = false,
  ) {
    this.requireConversation(conversationId);
    if (!this.owner.history)
      throw new ConversationError(
        "unsupported",
        "This owner has no retained conversation history route.",
      );
    return this.owner.history(
      conversationId,
      z.int().nonnegative().parse(cursor),
      z.int().min(1).max(500).parse(limit),
      supervisionEvents,
    );
  }

  delivery(conversationId: string, queueId: string) {
    this.requireConversation(conversationId);
    return this.owner.delivery(conversationId, id.parse(queueId));
  }

  close() {
    this.journal.close();
  }

  private requireConversation(conversationId: string) {
    const reference = id.parse(conversationId);
    if (
      !this.scopedConversationOwner &&
      !this.journal.ownsConversation(this.scope, this.owner.routeId, reference)
    ) {
      throw new ConversationError(
        "not_found",
        "No conversation on this host belongs to this scope.",
      );
    }
  }

  private requireExecution(executionId: string) {
    if (
      !this.journal.ownsExecution(
        this.scope,
        this.owner.routeId,
        id.parse(executionId),
      )
    ) {
      throw new ConversationError(
        "not_found",
        "No execution on this host belongs to this scope.",
      );
    }
  }

  private async resolveResources(
    resources: NonNullable<StartConversation["resources"]>,
  ) {
    const roots = [
      this.workspace,
      ...(await Promise.all(this.resourceRoots.map((root) => realpath(root)))),
    ];
    const resolvePath = async (path: string) => {
      if (!isAbsolute(path)) {
        throw new ConversationError(
          "validation",
          "Choose an absolute resource path.",
        );
      }
      if (!roots.some((root) => isWithin(root, path))) {
        throw new ConversationError(
          "resource_scope",
          "The resource is outside the authorized roots.",
        );
      }
      let location: string;
      try {
        location = await realpath(path);
      } catch (error) {
        if (
          error instanceof Error &&
          "code" in error &&
          error.code === "ENOENT"
        ) {
          throw new ConversationError(
            "resource_unavailable",
            "The selected resource location is unavailable.",
          );
        }
        throw error;
      }
      if (!roots.some((root) => isWithin(root, location))) {
        throw new ConversationError(
          "resource_scope",
          "The resource is outside the authorized roots.",
        );
      }
      return location;
    };
    const { instructions, mcp, skills } = resources;
    return {
      ...(instructions
        ? {
            instructions: {
              ...instructions,
              store: await resolvePath(instructions.store),
            },
          }
        : {}),
      ...(mcp
        ? {
            mcp: await Promise.all(
              mcp.map(async (entry) => ({
                ...entry,
                store: await resolvePath(entry.store),
              })),
            ),
          }
        : {}),
      ...(skills
        ? {
            skills: await Promise.all(
              skills.map(async (entry) => ({
                ...entry,
                export: await resolvePath(entry.export),
              })),
            ),
          }
        : {}),
    };
  }

  private async mutate(
    kind: JournalEntry["kind"],
    operationId: string,
    intent: unknown[],
    prepare: () => Prepare | Promise<Prepare>,
    recoverUnsubmitted = false,
  ) {
    const digest = hash([kind, intent]);
    const existing = this.journal.get(this.scope, operationId);
    if (existing)
      return this.repeat(
        existing,
        digest,
        recoverUnsubmitted ? prepare : undefined,
      );

    const { dispatch, ...target } = await prepare();
    const { created, entry } = this.journal.claim({
      operationId,
      scope: this.scope,
      digest,
      kind,
      routeId: this.owner.routeId,
      ownerOperationId: randomUUID(),
      status: "pending",
      ...target,
    });
    if (!created)
      return this.repeat(
        entry,
        digest,
        recoverUnsubmitted ? prepare : undefined,
      );
    return this.dispatch(entry, dispatch);
  }

  private async dispatch(entry: JournalEntry, dispatch: Prepare["dispatch"]) {
    let receipt: OwnerReceipt;
    try {
      receipt = await dispatch(entry.ownerOperationId);
    } catch (error) {
      const confirmedFailure =
        error instanceof ManagerHostError && !error.uncertain;
      return operation(
        this.journal.finish(entry, {
          status: confirmedFailure
            ? error.code === "unsupported"
              ? "unsupported"
              : "failed"
            : "uncertain",
          error: confirmedFailure
            ? { code: error.code, message: error.message }
            : {
                code: "uncertain",
                message:
                  "The owner receipt could not be confirmed. Inspect this operation.",
              },
        }),
      );
    }
    return operation(this.observe(entry, receipt));
  }

  private async repeat(
    entry: JournalEntry,
    digest: string,
    recover?: () => Prepare | Promise<Prepare>,
  ) {
    if (entry.digest !== digest) {
      throw new ConversationError(
        "conflict",
        "This operation key already names a different request.",
      );
    }
    const observed = await this.reconcile(entry, recover !== undefined);
    if (recover && observed.error?.code === "owner_operation_missing") {
      const { dispatch } = await recover();
      return this.dispatch(observed, dispatch);
    }
    return operation(observed);
  }

  private requireRoute(entry: JournalEntry) {
    if (entry.routeId !== this.owner.routeId) {
      throw new ConversationError(
        "owner_changed",
        "Recover this operation on its original manager host.",
      );
    }
  }

  private async reconcile(
    entry: JournalEntry,
    distinguishMissingStart = false,
  ) {
    this.requireRoute(entry);
    if (entry.kind === "batch") return entry;
    if (entry.status !== "uncertain" && entry.status !== "pending")
      return entry;
    let receipt: Awaited<ReturnType<ConversationOwner["lookup"]>>;
    try {
      receipt = await this.owner.lookup(entry.ownerOperationId, entry);
    } catch (error) {
      if (error instanceof ManagerHostError && error.code === "not_found") {
        return this.journal.finish(entry, {
          status: "uncertain",
          error: {
            code:
              distinguishMissingStart &&
              entry.kind === "start" &&
              !entry.ownerAttemptId
                ? "owner_operation_missing"
                : "uncertain",
            message: "The owner has no confirmed receipt for this operation.",
          },
        });
      }
      if (
        error instanceof ManagerHostError &&
        error.code === "host_unavailable"
      ) {
        return this.journal.finish(entry, {
          status: "uncertain",
          error: { code: error.code, message: error.message },
        });
      }
      throw error;
    }
    return this.observe(entry, receipt.operation, receipt.sdk_evidence);
  }

  private observe(
    entry: JournalEntry,
    receipt: OwnerReceipt,
    evidence?: unknown,
  ) {
    if (
      receipt.operation_id !== entry.ownerOperationId ||
      (entry.ownerAttemptId &&
        receipt.child_operation_id !== entry.ownerAttemptId)
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The receipt does not match the recorded operation.",
      );
    }
    const ownerAttemptId = receipt.child_operation_id;
    if (
      receipt.status === "completed" &&
      ["start", "fork", "resume"].includes(entry.kind)
    ) {
      const result = launchResult.safeParse(receipt.result);
      if (result.success) {
        if (
          (entry.kind === "resume" &&
            result.data.conversation_id !== entry.conversationId) ||
          (entry.kind === "fork" &&
            result.data.conversation_id === entry.parentConversationId)
        ) {
          throw new ConversationError(
            "receipt_mismatch",
            "The owner returned a different conversation binding than requested.",
          );
        }
        return this.journal.finish(entry, {
          status: "completed",
          ownerAttemptId,
          conversationId: result.data.conversation_id,
          resourceSnapshotRef: result.data.resource_snapshot_ref,
          resourceWarnings: result.data.resource_warnings,
          error: null,
        });
      }
    }
    if (receipt.status === "completed" && entry.kind === "native-start") {
      const result = nativeResult.safeParse(receipt.result);
      if (result.success)
        return this.journal.finish(entry, {
          status: "completed",
          ownerAttemptId,
          executionId: result.data.execution_id,
          error: null,
        });
    }
    if (receipt.status === "completed" && entry.kind === "native-stop") {
      return this.journal.finish(entry, {
        status: "completed",
        ownerAttemptId,
        error: null,
      });
    }
    if (receipt.status === "completed" || receipt.status === "uncertain") {
      // Conversation Manager retains the exact send receipt independently of the host wrapper.
      const candidate =
        receipt.status === "completed" ? receipt.result : evidence;
      const sent = sendEvidence.safeParse(candidate);
      if (
        entry.kind === "send" &&
        sent.success &&
        sent.data.operation_id === ownerAttemptId
      ) {
        return this.journal.finish(entry, {
          status: "accepted",
          ownerAttemptId,
          turnId: sent.data.result.turn_id,
          error: null,
        });
      }
      if (entry.kind === "queue") {
        const queued = queueEvidence.safeParse(candidate);
        if (
          queued.success &&
          queued.data.operation_id === ownerAttemptId &&
          queued.data.result.items.some(
            ({ queue_id }) => queue_id === ownerAttemptId,
          )
        ) {
          return this.journal.finish(entry, {
            status: "accepted",
            ownerAttemptId,
            error: null,
          });
        }
      }
      if (["close", "interrupt", "steer", "answer"].includes(entry.kind)) {
        const control = controlEvidence.safeParse(candidate);
        if (control.success && control.data.operation_id === ownerAttemptId) {
          return this.journal.finish(entry, {
            status: control.data.status,
            ownerAttemptId,
            error: control.data.error ?? null,
          });
        }
      }
      // A startup receipt alone cannot recreate a binding. The host repairs the
      // binding on lookup and returns its conversation ID in the outer result.
      const confirmedLaunch =
        entry.kind === "start" && launchEvidence.safeParse(evidence).success;
      return this.journal.finish(entry, {
        status: "uncertain",
        ownerAttemptId,
        error: {
          code: "uncertain",
          message: confirmedLaunch
            ? "Startup evidence exists, but the owner has not confirmed a conversation binding."
            : "The operation has no confirmed result yet.",
        },
      });
    }
    return this.journal.finish(entry, {
      status:
        receipt.error?.code === "unsupported" ? "unsupported" : receipt.status,
      ownerAttemptId,
      error: receipt.error ?? {
        code: receipt.status,
        message: "The owner declined the operation.",
      },
    });
  }
}
