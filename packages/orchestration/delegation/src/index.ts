import { randomUUID } from "node:crypto";
import { isAbsolute, resolve } from "node:path";
import {
  ConversationJournal,
  type JournalEntry,
} from "@conductor/conversation/journal";
import {
  assertWithin,
  ConversationError,
  hash,
  openWorkspaceScope,
  resolveWorkspaceDirectory,
} from "@conductor/conversation/scope";
import {
  type DelegationOwner,
  type JsonValue,
  ManagerHostError,
  type OwnerReceipt,
} from "@conductor/manager-suite";
import { z } from "zod";

import { readAssignmentTask } from "./assignment-observation.js";
import { AssignmentCancellation } from "./cancellation.js";
import {
  type AssignmentIntent,
  assignedTurnResult,
  assignmentInput,
  delegationAdoptionInput,
  delegationCancellationInput,
  delegationCollectionInput,
  delegationEventsInput,
  delegationGroupInput,
  delegationGroupWaitInput,
  delegationReassignmentInput,
  delegationWaitInput,
  eventsPage,
  evidenceSchema,
  id,
  peerMessageIdInput,
  peerMessageInput,
  retainedDelegationBinding,
  task,
  type taskWithResult,
} from "./contracts.js";
import { ParentNotifications } from "./parent-notification.js";
import { PeerMessaging } from "./peer-messaging.js";
import { readUntilAborted, waitUntil } from "./waiting.js";

export {
  assignmentInput,
  delegationAdoptionInput,
  delegationCancellationInput,
  delegationCollectionInput,
  delegationEventsInput,
  delegationGroupInput,
  delegationGroupWaitInput,
  delegationIdInput,
  delegationOperationInput,
  delegationReassignmentInput,
  delegationWaitInput,
  peerMessageIdInput,
  peerMessageInput,
} from "./contracts.js";

function admission(entry: JournalEntry) {
  return {
    operationId: entry.operationId,
    status: entry.status,
    assignmentId: entry.assignmentId,
    attemptId: entry.assignmentAttemptId,
    parentConversationId: entry.parentConversationId,
    childConversationId: entry.conversationId,
    turnId: entry.turnId,
    error: entry.error,
  };
}

function assignmentStatus(
  entry: JournalEntry,
  task: z.infer<typeof taskWithResult>,
) {
  const carrierReceipt = task.carrier_receipt;
  return {
    assignmentId: task.task_id,
    attemptId: task.attempt_id,
    parentConversationId: entry.parentConversationId,
    childConversationId: task.execution_id,
    turnId: task.turn_id,
    status: task.status,
    executionOutcome: task.execution_outcome ?? null,
    reportAccepted: task.result !== null && carrierReceipt !== undefined,
    carrierMessageId: carrierReceipt?.message_id ?? null,
    reportAcknowledged: carrierReceipt?.acknowledged ?? null,
  };
}

function acceptedReport(task: z.infer<typeof taskWithResult>) {
  if (!task.result || !task.carrier_receipt) return null;
  return {
    outcome: task.result.outcome,
    report: task.result.report,
    artifacts: task.result.artifacts,
    carrierMessageId: task.carrier_receipt.message_id,
    acknowledged: task.carrier_receipt.acknowledged,
  };
}

type MemberObservation = {
  admission: ReturnType<typeof admission>;
  assignment: ReturnType<typeof assignmentStatus> | null;
  result: ReturnType<typeof acceptedReport>;
  observationError: { code: string; message: string } | null;
};

function observation(entry: JournalEntry): MemberObservation {
  return {
    admission: admission(entry),
    assignment: null,
    result: null,
    observationError: null,
  };
}

function settled(member: MemberObservation) {
  return member.assignment
    ? member.assignment.reportAccepted ||
        ["failed", "cancelled"].includes(member.assignment.status)
    : ["failed", "unsupported"].includes(member.admission.status);
}

function isAdmissionOpen(entry: JournalEntry) {
  return ["queued", "pending", "uncertain"].includes(entry.status);
}

function assignmentDigest(
  intent: AssignmentIntent,
  cwd: string,
  parentConversationId?: string,
  notifyParent?: boolean,
) {
  return hash([
    "delegate",
    {
      ...intent,
      cwd,
      parentConversationId,
      ...(notifyParent ? { notifyParent } : {}),
    },
  ]);
}

export class DelegationService {
  private readonly notifications: ParentNotifications;
  private readonly peerMessaging: PeerMessaging;
  private readonly cancellation: AssignmentCancellation;

  private constructor(
    private readonly owner: DelegationOwner,
    private readonly journal: ConversationJournal,
    private readonly workspace: string,
    private readonly scope: string,
    private readonly suiteParent?: string,
  ) {
    this.notifications = new ParentNotifications(
      owner,
      journal,
      scope,
      (id) => this.ownsParent(id),
      suiteParent ? "the Suite Chat delegation result command" : undefined,
    );
    this.peerMessaging = new PeerMessaging(owner, journal);
    this.cancellation = new AssignmentCancellation(owner, journal);
  }

  static async openSuiteChat(options: {
    owner: DelegationOwner;
    stateDirectory: string;
    workspace: string;
    chatScope: string;
    startupOperation: string;
    conversationId: string;
    retainedStart?: OwnerReceipt;
  }) {
    const { workspace } = await openWorkspaceScope(options.workspace);
    const journal = new ConversationJournal(options.stateDirectory);
    try {
      const launch = journal.get(
        `suite-chat:${options.chatScope}`,
        options.startupOperation,
      );
      const retained = options.retainedStart;
      const retainedResult = z
        .object({ conversation_id: id })
        .safeParse(retained?.result);
      const launchedThroughConductor =
        launch?.kind === "suite-chat" &&
        launch.routeId === options.owner.routeId &&
        launch.status === "completed" &&
        launch.ownerAttemptId === options.conversationId;
      const launchedThroughSuite =
        retained?.tool === "start_conversation" &&
        retained.status === "completed" &&
        retained.operation_id === options.startupOperation &&
        retained.child_operation_id === options.conversationId &&
        retainedResult.data?.conversation_id === options.conversationId;
      if (!launchedThroughConductor && !launchedThroughSuite) {
        throw new ConversationError(
          "not_found",
          "The parent does not match a completed Suite Chat launch.",
        );
      }
      return new DelegationService(
        options.owner,
        journal,
        workspace,
        `suite-delegation:${options.chatScope}`,
        options.conversationId,
      );
    } catch (error) {
      journal.close();
      throw error;
    }
  }

  static async open(options: {
    owner: DelegationOwner;
    stateDirectory: string;
    workspace: string;
    authority?: string;
  }) {
    const { workspace, scope } = await openWorkspaceScope(
      options.workspace,
      options.authority,
    );
    return new DelegationService(
      options.owner,
      new ConversationJournal(options.stateDirectory),
      workspace,
      scope,
    );
  }

  async assign(input: z.infer<typeof assignmentInput>) {
    const { operationId, parentConversationId, notifyParent, ...intent } =
      assignmentInput.parse(input);
    const cwd = resolve(this.workspace, intent.cwd);
    assertWithin(this.workspace, cwd);
    const digest = assignmentDigest(
      intent,
      cwd,
      parentConversationId,
      notifyParent,
    );
    const previous = this.journal.get(this.scope, operationId);
    if (previous)
      return this.repeat(previous, digest, async () => {
        this.checkParent(parentConversationId, notifyParent);
        const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
        return this.dispatch(previous, { ...intent, cwd: directory });
      });

    this.checkParent(parentConversationId, notifyParent);
    const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
    const { created, entry } = this.journal.claim({
      kind: "delegate",
      scope: this.scope,
      routeId: this.owner.routeId,
      operationId,
      ownerOperationId: randomUUID(),
      status: "pending",
      digest,
      parentConversationId,
      notifyParent,
    });
    if (!created)
      return this.repeat(entry, digest, () =>
        this.dispatch(entry, { ...intent, cwd: directory }),
      );
    return admission(await this.dispatch(entry, { ...intent, cwd: directory }));
  }

  async adopt(input: z.input<typeof delegationAdoptionInput>) {
    const request = delegationAdoptionInput.parse(input);
    const { operationId, sourceOperationId, assignmentId, attemptId } = request;
    const digest = hash([
      "adopt",
      sourceOperationId,
      assignmentId,
      attemptId,
      this.suiteParent,
    ]);
    const accept = (entry: JournalEntry) => {
      if (
        entry.kind !== "delegate" ||
        entry.scope !== this.scope ||
        entry.routeId !== this.owner.routeId ||
        entry.operationId !== operationId ||
        entry.digest !== digest
      )
        throw new ConversationError(
          "conflict",
          "The operation key or owner assignment already has a binding in this journal.",
        );
      return admission(entry);
    };
    const existing = this.journal.get(this.scope, operationId);
    if (existing) return accept(existing);
    if (!this.owner.inspectDelegationBinding)
      throw new ConversationError(
        "unsupported",
        "This owner cannot verify retained delegation bindings.",
      );
    const proof = retainedDelegationBinding.safeParse(
      await this.owner.inspectDelegationBinding(request),
    );
    if (
      !proof.success ||
      proof.data.source_operation_id !== sourceOperationId ||
      proof.data.task_id !== assignmentId ||
      proof.data.attempt_id !== attemptId ||
      !isAbsolute(proof.data.cwd)
    )
      throw new ConversationError(
        "receipt_mismatch",
        "The owner returned a different assignment binding.",
      );
    assertWithin(this.workspace, proof.data.cwd);
    return accept(
      this.journal.claimAdoption({
        kind: "delegate",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId,
        ownerOperationId: sourceOperationId,
        ownerAttemptId: assignmentId,
        status: "completed",
        digest,
        assignmentId,
        assignmentAttemptId: attemptId,
        conversationId: proof.data.conversation_id,
        turnId: proof.data.turn_id,
        parentConversationId: this.suiteParent,
      }),
    );
  }

  private async dispatch(
    entry: JournalEntry,
    intent: AssignmentIntent,
    concurrent?: boolean,
    peerGroupId?: string,
  ) {
    let receipt: OwnerReceipt;
    try {
      receipt = await this.owner.delegateConversation({
        ...intent,
        operationId: entry.ownerOperationId,
        concurrent,
        ...(peerGroupId ? { peerGroupId } : {}),
      });
    } catch (error) {
      const confirmed =
        error instanceof ManagerHostError &&
        !error.uncertain &&
        error.code !== "host_unavailable";
      return this.journal.finish(entry, {
        status: confirmed
          ? error.code === "unsupported"
            ? "unsupported"
            : "failed"
          : "uncertain",
        error: confirmed
          ? { code: error.code, message: error.message }
          : {
              code: "uncertain",
              message:
                "The owner has not confirmed assignment. Inspect this operation.",
            },
      });
    }
    return this.observe(entry, receipt);
  }

  async assignGroup(input: z.input<typeof delegationGroupInput>) {
    const request = delegationGroupInput.parse(input);
    const {
      operationId,
      parentConversationId,
      notifyParent,
      peerMessaging,
      concurrency,
      assignments,
    } = request;
    this.checkParent(parentConversationId, notifyParent);
    const ownerOperationId = randomUUID();
    const proposed = assignments.map((member, index) => ({
      member,
      key: `delegation-member-${hash([ownerOperationId, index])}`,
    }));
    const memberOperationIds = proposed.map(({ key }) => key);
    const digest = hash(["delegation-group", request]);
    const group = this.journal.claimGroup(
      {
        kind: "delegation-group",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId,
        ownerOperationId,
        status: "pending",
        digest,
        parentConversationId,
        memberOperationIds,
      },
      proposed.map(({ member, key }) => ({
        kind: "delegate",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId: key,
        ownerOperationId: randomUUID(),
        status: "queued",
        digest: assignmentDigest(
          member,
          resolve(this.workspace, member.cwd),
          parentConversationId,
          notifyParent,
        ),
        parentConversationId,
        notifyParent,
      })),
    );
    if (group.kind !== "delegation-group" || group.digest !== digest) {
      throw new ConversationError(
        "conflict",
        "This operation key already names a different request.",
      );
    }
    this.checkGroupRoute(group);
    const members = this.journal.groupMembers(group);
    const intents = new Map(
      members.map((member, index) => [member.operationId, assignments[index]]),
    );

    await this.observeMembers(
      members.filter(
        ({ status }) => status === "pending" || status === "uncertain",
      ),
      AbortSignal.timeout(1500),
    );
    while (true) {
      const queued = this.journal.startQueuedAssignments(group, concurrency);
      if (!queued.length) break;
      const dispatched = await Promise.allSettled(
        queued.map(async (entry) => {
          const intent = intents.get(entry.operationId);
          if (!intent)
            throw new ConversationError(
              "operation_state",
              "The recorded group member has no submitted intent.",
            );
          await this.dispatchGroupMember(
            entry,
            intent,
            concurrency > 1,
            peerMessaging ? group.ownerOperationId : undefined,
          );
        }),
      );
      for (const result of dispatched) {
        if (result.status === "rejected") throw result.reason;
      }
    }
    const admitted = this.journal.groupMembers(group);
    const admissionStatus = admitted.some(isAdmissionOpen)
      ? "pending"
      : "completed";
    if (admissionStatus === "completed")
      this.journal.finish(group, { status: "completed" });
    return {
      groupId: group.operationId,
      admissionStatus,
      members: admitted.map(admission),
    };
  }

  async collectGroup(input: z.input<typeof delegationCollectionInput>) {
    const { groupId, offset, limit } = delegationCollectionInput.parse(input);
    const group = this.requireGroup(groupId);
    const members = this.journal.groupMembers(group);
    const snapshots = await this.observeMembers(
      members.slice(offset, offset + limit),
      AbortSignal.timeout(5000),
    );
    return {
      groupId,
      memberCount: members.length,
      nextOffset:
        offset + snapshots.length < members.length
          ? offset + snapshots.length
          : null,
      members: snapshots,
    };
  }

  async sendPeerMessage(input: z.input<typeof peerMessageInput>) {
    const message = peerMessageInput.parse(input);
    return this.peerMessaging.send(this.requireGroup(message.groupId), message);
  }

  async inspectPeerMessage(input: z.input<typeof peerMessageIdInput>) {
    const { groupId, operationId } = peerMessageIdInput.parse(input);
    return this.peerMessaging.inspect(this.requireGroup(groupId), operationId);
  }

  async waitGroup(input: z.input<typeof delegationGroupWaitInput>) {
    const { groupId, timeoutMs } = delegationGroupWaitInput.parse(input);
    const group = this.requireGroup(groupId);
    const members = this.journal.groupMembers(group);
    const { timedOut, snapshot } = await waitUntil(
      timeoutMs,
      members.map(observation),
      (previous, signal) =>
        this.observeMembers(this.journal.groupMembers(group), signal, previous),
      (current) => current.every(settled),
    );
    return {
      groupId,
      timedOut,
      members: snapshot.map(({ result: _, ...member }) => member),
    };
  }

  async waitAssignment(input: z.input<typeof delegationWaitInput>) {
    const { assignmentId, timeoutMs } = delegationWaitInput.parse(input);
    const entry = this.requireAssignment(assignmentId);
    const { timedOut, snapshot } = await waitUntil(
      timeoutMs,
      observation(entry),
      (previous, signal) => this.observeMember(entry, signal, previous),
      settled,
    );
    return { timedOut, ...snapshot };
  }

  async inspectOperation(operationId: string) {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    if (entry?.kind !== "delegate") {
      throw new ConversationError(
        "not_found",
        "No delegation operation in this scope has that key.",
      );
    }
    return admission(await this.reconcile(entry));
  }

  suiteChildren(after: number) {
    if (!this.suiteParent)
      throw new ConversationError(
        "unsupported",
        "This command requires a Suite Chat.",
      );
    const page = this.journal.list(this.scope, this.owner.routeId, after, 100);
    return {
      children: page.records
        .map(({ entry }) => entry)
        .filter(
          (entry) =>
            entry.kind === "delegate" &&
            entry.status === "completed" &&
            entry.parentConversationId === this.suiteParent &&
            entry.assignmentId &&
            entry.assignmentAttemptId &&
            entry.conversationId,
        )
        .map(admission),
      nextAfter: page.nextAfter,
    };
  }

  async inspect(assignmentId: string) {
    const { task, entry } = await this.readAssignment(assignmentId);
    return assignmentStatus(entry, task);
  }

  async cancelAssignment(input: z.input<typeof delegationCancellationInput>) {
    const { assignmentId, attemptId, operationId } =
      delegationCancellationInput.parse(input);
    const assignment = this.requireAssignment(assignmentId);
    if (assignment.assignmentAttemptId !== attemptId)
      throw new ConversationError(
        "conflict",
        "Cancellation must target the recorded assignment attempt.",
      );
    return this.cancellation.cancel(assignment, operationId);
  }

  async inspectCancellation(operationId: string) {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    if (
      entry?.kind !== "delegate-cancel" ||
      entry.routeId !== this.owner.routeId
    )
      throw new ConversationError(
        "not_found",
        "No cancellation on this host belongs to this scope.",
      );
    return this.cancellation.inspect(entry);
  }

  async reassign(input: z.input<typeof delegationReassignmentInput>) {
    const { assignmentId, attemptId, operationId, ...intent } =
      delegationReassignmentInput.parse(input);
    const predecessor = this.requireAssignment(assignmentId);
    if (predecessor.assignmentAttemptId !== attemptId)
      throw new ConversationError(
        "conflict",
        "Reassignment must target the recorded assignment attempt.",
      );
    const cwd = resolve(this.workspace, intent.cwd);
    assertWithin(this.workspace, cwd);
    const digest = hash([
      "reassign",
      predecessor.operationId,
      assignmentId,
      attemptId,
      { ...intent, cwd },
    ]);
    const existing = this.journal.get(this.scope, operationId);
    const { created, entry } = existing
      ? { created: false, entry: existing }
      : await this.admitReplacement(
          predecessor,
          operationId,
          digest,
          intent,
          cwd,
        );
    if (entry.operationId !== operationId)
      throw new ConversationError(
        "conflict",
        "This attempt already has a recorded replacement.",
      );
    if (
      entry.kind !== "delegate" ||
      entry.routeId !== this.owner.routeId ||
      entry.predecessorOperationId !== predecessor.operationId ||
      entry.digest !== digest ||
      !entry.launch
    )
      throw new ConversationError(
        "conflict",
        "The operation key already names a different request.",
      );
    const directory = entry.launch.cwd;
    const dispatch = async () => {
      if (
        (await resolveWorkspaceDirectory(this.workspace, directory)) !==
        directory
      )
        throw new ConversationError(
          "workspace_scope",
          "The recorded replacement directory has changed.",
        );
      return this.dispatch(entry, { ...intent, cwd: directory });
    };
    const replacement = created
      ? await dispatch()
      : await this.reconcile(entry, undefined, dispatch);
    return {
      ...admission(replacement),
      previousAssignmentId: assignmentId,
      previousAttemptId: attemptId,
    };
  }

  async lineage(assignmentId: string) {
    const entry = this.requireAssignment(assignmentId);
    const previous = entry.predecessorOperationId
      ? this.journal.get(this.scope, entry.predecessorOperationId)
      : undefined;
    const successor = this.journal.replacementOf(entry);
    return {
      assignmentId,
      attemptId: entry.assignmentAttemptId,
      previous:
        previous?.kind === "delegate" && previous.routeId === entry.routeId
          ? admission(previous)
          : null,
      replacement: successor
        ? admission(await this.reconcile(successor))
        : null,
    };
  }

  private async admitReplacement(
    predecessor: JournalEntry,
    operationId: string,
    digest: string,
    intent: AssignmentIntent,
    cwd: string,
  ) {
    await this.requireSettledPredecessor(predecessor);
    this.checkParent(
      predecessor.parentConversationId ?? undefined,
      predecessor.notifyParent ?? undefined,
    );
    const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
    return this.journal.claimReplacement(
      {
        kind: "delegate",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId,
        ownerOperationId: randomUUID(),
        status: "pending",
        digest,
        predecessorOperationId: predecessor.operationId,
        parentConversationId: predecessor.parentConversationId,
        notifyParent: predecessor.notifyParent,
        launch: {
          cwd: directory,
          provider: intent.provider,
          environmentId: intent.environmentId,
        },
      },
      predecessor,
    );
  }

  private async requireSettledPredecessor(entry: JournalEntry) {
    const { conversationId, turnId } = entry;
    if (entry.status !== "completed" || !conversationId || !turnId)
      throw new ConversationError(
        "assignment_not_ready",
        "The previous assignment has no confirmed conversation and turn.",
      );
    const task = await readAssignmentTask(this.owner, entry);
    if (!["completed", "failed", "cancelled"].includes(task.status))
      throw new ConversationError(
        "assignment_not_settled",
        "Wait for the previous assignment to settle before reassigning it.",
      );
    if (!this.owner.result)
      throw new ConversationError(
        "unsupported",
        "This owner cannot verify the previous assigned turn.",
      );
    let raw: JsonValue;
    try {
      raw = await this.owner.result(conversationId, turnId);
    } catch (error) {
      if (error instanceof ManagerHostError && error.code === "not_found")
        throw new ConversationError(
          "assignment_not_settled",
          "The previous assigned turn has no confirmed terminal result.",
        );
      throw error;
    }
    const result = assignedTurnResult.safeParse(raw);
    if (!result.success || result.data.turn_id !== turnId)
      throw new ConversationError(
        "receipt_mismatch",
        "The owner returned different evidence for the previous assigned turn.",
      );
  }

  async result(assignmentId: string) {
    const { task } = await this.readAssignment(assignmentId);
    return {
      assignmentId: task.task_id,
      attemptId: task.attempt_id,
      status: task.status,
      result: acceptedReport(task),
    };
  }

  get scheduledRoute() {
    return `delegation:${hash([this.scope, this.owner.routeId])}`;
  }

  operationChanges(after: number, limit: number) {
    return this.journal.changes(
      this.scope,
      this.owner.routeId,
      ["delegate"],
      after,
      limit,
    );
  }

  async notifyParent(assignmentId: string, signal?: AbortSignal) {
    const { task, entry } = await this.readAssignment(assignmentId, signal);
    const parentConversationId = entry.parentConversationId;
    if (!parentConversationId) {
      throw new ConversationError(
        "parent_unbound",
        "This assignment has no recorded parent conversation.",
      );
    }
    const report = acceptedReport(task);
    if (!report)
      throw new ConversationError(
        "report_not_ready",
        "The owner has not accepted a report for this attempt.",
      );
    return this.notifications.notify(
      {
        assignmentId,
        attemptId: task.attempt_id,
        parentConversationId,
        carrierMessageId: report.carrierMessageId,
        outcome: report.outcome,
      },
      signal,
    );
  }

  parentNotification(assignmentId: string) {
    const entry = this.requireAssignment(assignmentId);
    return this.notifications.inspect(assignmentId, entry.assignmentAttemptId);
  }

  watchParentNotifications(
    signal: AbortSignal,
    onFailure: (assignmentId: string, error: unknown) => void,
  ) {
    return this.notifications.watch(
      signal,
      (entry, attemptSignal) => this.notifyCandidate(entry, attemptSignal),
      onFailure,
    );
  }

  sweepParentNotifications(
    after: string,
    onFailure: (id: string, error: unknown) => void,
  ) {
    return this.notifications.sweep(
      after,
      (entry, signal) => this.notifyCandidate(entry, signal),
      onFailure,
    );
  }

  private async notifyCandidate(entry: JournalEntry, signal: AbortSignal) {
    const assignment = entry.assignmentId
      ? entry
      : await this.reconcile(entry, signal);
    if (assignment.assignmentId && !signal.aborted) {
      await this.notifyParent(assignment.assignmentId, signal);
    }
  }

  async events(input: z.infer<typeof delegationEventsInput>) {
    const {
      assignmentId,
      afterSequence = 0,
      limit = 50,
    } = delegationEventsInput.parse(input);
    const entry = this.requireAssignment(assignmentId);
    const page = eventsPage.parse(
      await this.owner.delegationEvents(assignmentId, afterSequence, limit),
    );
    let sequence = afterSequence;
    for (const event of page.events) {
      if (
        event.task_id !== assignmentId ||
        event.attempt_id !== entry.assignmentAttemptId ||
        event.sequence <= sequence
      ) {
        throw new ConversationError(
          "receipt_mismatch",
          "Report events do not match the recorded assignment attempt.",
        );
      }
      sequence = event.sequence;
    }
    if (
      page.task_id !== assignmentId ||
      page.next_after !== sequence ||
      page.events.length > limit
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The owner returned an invalid assignment event page.",
      );
    }
    return {
      assignmentId,
      nextAfter: page.next_after,
      events: page.events.map((event) => ({
        type: event.type,
        sequence: event.sequence,
        attemptId: event.attempt_id,
        outcome: event.outcome,
        carrierMessageId: event.carrier_message_id,
      })),
    };
  }

  close() {
    this.journal.close();
  }

  private ownsParent(conversationId: string) {
    if (this.suiteParent !== undefined)
      return conversationId === this.suiteParent;
    return this.journal.ownsConversation(
      this.scope,
      this.owner.routeId,
      conversationId,
    );
  }

  private checkParent(parentConversationId?: string, notifyParent?: boolean) {
    if (notifyParent && !parentConversationId) {
      throw new ConversationError(
        "validation",
        "Parent notification requires a parent conversation.",
      );
    }
    if (parentConversationId && !this.ownsParent(parentConversationId)) {
      throw new ConversationError(
        "not_found",
        "The parent conversation does not belong to this scope and host.",
      );
    }
  }

  private requireGroup(groupId: string) {
    const group = this.journal.get(this.scope, groupId);
    if (group?.kind !== "delegation-group") {
      throw new ConversationError(
        "not_found",
        "No delegation group in this scope has that ID.",
      );
    }
    this.checkGroupRoute(group);
    return group;
  }

  private checkGroupRoute(group: JournalEntry) {
    if (group.routeId !== this.owner.routeId) {
      throw new ConversationError(
        "owner_changed",
        "Recover this delegation group on its original owner.",
      );
    }
  }

  private async dispatchGroupMember(
    entry: JournalEntry,
    intent: AssignmentIntent,
    concurrent: boolean,
    peerGroupId?: string,
  ) {
    let cwd: string;
    try {
      cwd = await resolveWorkspaceDirectory(
        this.workspace,
        resolve(this.workspace, intent.cwd),
      );
    } catch (error) {
      const failure =
        error instanceof ConversationError
          ? { code: error.code, message: error.message }
          : {
              code: "workspace_scope",
              message: "The assignment directory could not be opened.",
            };
      return this.journal.finish(entry, { status: "failed", error: failure });
    }
    try {
      return await this.dispatch(
        entry,
        { ...intent, cwd },
        concurrent || undefined,
        peerGroupId,
      );
    } catch (error) {
      if (!(error instanceof ConversationError || error instanceof z.ZodError))
        throw error;
      return this.journal.finish(entry, {
        status: "uncertain",
        error: {
          code: "receipt_mismatch",
          message: "The owner returned an invalid assignment receipt.",
        },
      });
    }
  }

  private async observeMembers(
    entries: JournalEntry[],
    signal?: AbortSignal,
    previous?: MemberObservation[],
  ) {
    const snapshots = [];
    for (let offset = 0; offset < entries.length; offset += 8) {
      snapshots.push(
        ...(await Promise.all(
          entries
            .slice(offset, offset + 8)
            .map((entry, index) =>
              this.observeMember(entry, signal, previous?.[offset + index]),
            ),
        )),
      );
    }
    return snapshots;
  }

  private async observeMember(
    entry: JournalEntry,
    signal?: AbortSignal,
    previous = observation(entry),
  ): Promise<MemberObservation> {
    let current = { ...previous, admission: admission(entry) };
    if (
      ((previous.assignment || !entry.assignmentId) && settled(current)) ||
      entry.status === "queued" ||
      signal?.aborted
    )
      return current;
    try {
      const observed = await this.reconcile(entry, signal);
      current = {
        ...current,
        admission: admission(observed),
        observationError: null,
      };
      if (!observed.assignmentId) return current;
      const { task } = await this.readAssignment(observed.assignmentId, signal);
      return {
        admission: current.admission,
        assignment: assignmentStatus(observed, task),
        result: acceptedReport(task),
        observationError: null,
      };
    } catch (error) {
      if (signal?.aborted) return current;
      if (
        !(
          error instanceof ConversationError ||
          error instanceof ManagerHostError ||
          error instanceof z.ZodError
        )
      )
        throw error;
      const failure =
        error instanceof z.ZodError
          ? {
              code: "receipt_mismatch",
              message: "The owner returned invalid assignment evidence.",
            }
          : { code: error.code, message: error.message };
      return { ...current, observationError: failure };
    }
  }

  private requireAssignment(assignmentId: string) {
    const entry = this.journal.assignment(
      this.scope,
      this.owner.routeId,
      id.parse(assignmentId),
    );
    if (!entry?.assignmentAttemptId) {
      throw new ConversationError(
        "not_found",
        "No assignment on this host belongs to this scope.",
      );
    }
    return { ...entry, assignmentAttemptId: entry.assignmentAttemptId };
  }

  private async readAssignment(assignmentId: string, signal?: AbortSignal) {
    const entry = this.requireAssignment(assignmentId);
    return { entry, task: await readAssignmentTask(this.owner, entry, signal) };
  }

  private async repeat(
    entry: JournalEntry,
    digest: string,
    dispatchIfMissing: () => Promise<JournalEntry>,
  ) {
    if (entry.kind !== "delegate" || entry.digest !== digest) {
      throw new ConversationError(
        "conflict",
        "This operation key already names a different request.",
      );
    }
    return admission(await this.reconcile(entry, undefined, dispatchIfMissing));
  }

  private async reconcile(
    entry: JournalEntry,
    signal?: AbortSignal,
    dispatchIfMissing?: () => Promise<JournalEntry>,
  ) {
    if (entry.routeId !== this.owner.routeId) {
      throw new ConversationError(
        "owner_changed",
        "Recover this assignment on its original owner.",
      );
    }
    if (entry.status !== "pending" && entry.status !== "uncertain")
      return entry;
    try {
      const { operation, sdk_evidence } = await readUntilAborted(
        () => this.owner.lookupDelegation(entry.ownerOperationId, signal),
        signal,
      );
      return this.observe(entry, operation, sdk_evidence);
    } catch (error) {
      if (
        !(error instanceof ManagerHostError) ||
        !["not_found", "host_unavailable"].includes(error.code)
      )
        throw error;
      if (
        error.code === "not_found" &&
        !entry.ownerAttemptId &&
        dispatchIfMissing
      )
        return dispatchIfMissing();
      return this.journal.finish(entry, {
        status: "uncertain",
        error: {
          code: error.code,
          message:
            "The original owner has no confirmed receipt for this operation.",
        },
      });
    }
  }

  private observe(
    entry: JournalEntry,
    receipt: OwnerReceipt,
    evidence?: JsonValue,
  ) {
    if (
      receipt.operation_id !== entry.ownerOperationId ||
      receipt.tool !== "delegate_conversation_task" ||
      (entry.ownerAttemptId &&
        entry.ownerAttemptId !== receipt.child_operation_id)
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The receipt does not match this assignment operation.",
      );
    }
    const ownerAttemptId = receipt.child_operation_id;
    const snapshot =
      receipt.status === "completed"
        ? task.parse(receipt.result)
        : evidenceSchema.safeParse(evidence).data?.task;
    if (
      receipt.status === "completed" &&
      (!snapshot?.execution_id || !snapshot.turn_id)
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The owner did not confirm the assigned conversation and turn.",
      );
    }
    if (
      snapshot &&
      (snapshot.task_id !== ownerAttemptId ||
        (entry.assignmentAttemptId &&
          entry.assignmentAttemptId !== snapshot.attempt_id) ||
        (entry.conversationId &&
          entry.conversationId !== snapshot.execution_id) ||
        (entry.turnId && entry.turnId !== snapshot.turn_id))
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The receipt references a different assignment attempt.",
      );
    }
    if (snapshot && entry.predecessorOperationId) {
      const predecessor = this.journal.get(
        entry.scope,
        entry.predecessorOperationId,
      );
      if (
        !predecessor ||
        predecessor.routeId !== entry.routeId ||
        snapshot.task_id === predecessor.assignmentId ||
        snapshot.attempt_id === predecessor.assignmentAttemptId ||
        snapshot.execution_id === predecessor.conversationId
      ) {
        throw new ConversationError(
          "receipt_mismatch",
          "The owner did not bind a fresh replacement attempt.",
        );
      }
    }
    const binding = snapshot
      ? {
          assignmentId: snapshot.task_id,
          assignmentAttemptId: snapshot.attempt_id,
          ...(snapshot.execution_id
            ? { conversationId: snapshot.execution_id }
            : {}),
          ...(snapshot.turn_id ? { turnId: snapshot.turn_id } : {}),
        }
      : {};
    const status =
      receipt.status === "uncertain" &&
      snapshot?.execution_id &&
      snapshot.turn_id
        ? "completed"
        : receipt.status;
    return this.journal.finish(entry, {
      status,
      ownerAttemptId,
      ...binding,
      error: status === "completed" ? null : (receipt.error ?? null),
    });
  }
}
