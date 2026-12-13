import { createHash } from "node:crypto";
import {
  type OperationIdentity,
  type OperationJournal,
  type OperationRecord,
  operationKey,
  type operationPageSchema,
  operationScope,
} from "@conductor/operations";
import {
  type JobControlAction,
  jobControl,
  jobControlReceipt,
  runnerJsonObject as jsonObject,
  RunnerError,
  type RunnerTransport,
  RunnerTransportError,
  runnerJson,
} from "@conductor/runner";
import {
  definitionReferenceSchema,
  type WorkflowDefinitions,
} from "@conductor/workflow-definitions";
import { z } from "zod";

export { RunnerError } from "@conductor/runner";

const fields = {
  key: operationKey,
  inputs: jsonObject.default({}),
  metadata: jsonObject.default({}),
};
export const workflowSubmissionSchema = z.union([
  z.strictObject({ ...fields, workflow: jsonObject }),
  z.strictObject({ ...fields, reference: definitionReferenceSchema }),
]);
export type WorkflowSubmission = z.input<typeof workflowSubmissionSchema>;

const state = z.enum([
  "queued",
  "running",
  "completed",
  "failed",
  "cancelled",
  "blocked",
  "uncertain",
]);
const jobId = z.string().min(1);
const approver = z
  .string()
  .min(1)
  .max(128)
  .refine((name) => name === name.trim() && !/\p{Cc}/u.test(name));
const humanDecision = z.enum(["approve", "reject"]);
const waitId = z.string().regex(/^WAIT-[a-f0-9-]{36}$/u);
const answerFields = z.strictObject({
  key: approver,
  decision: humanDecision,
  comment: z.string().max(2000).optional(),
});
const wait = z.looseObject({
  id: waitId,
  job_id: jobId,
  call_id: z.string(),
  opened_at: z.int().nonnegative(),
  expires_at: z.int().nonnegative(),
  resolved_at: z.int().nonnegative().nullable(),
  state: z.enum(["pending", "approved", "rejected", "expired", "cancelled"]),
  request: z.looseObject({ prompt: z.string(), responder: approver }),
  answer: answerFields
    .extend({ responder: approver, comment: z.string().nullable() })
    .nullable(),
});
const waits = z.looseObject({
  waits: z.array(z.looseObject({ sequence: z.int().positive(), wait })),
  next_after: z.int().nonnegative(),
  has_more: z.boolean(),
});
const continuationSchema = z.looseObject({
  id: z.string().min(1),
  parent_id: jobId,
  key: operationKey,
  state: z.string(),
  child_id: jobId.nullable(),
  error: runnerJson,
});
const continuationsSchema = z.looseObject({
  continuations: z.array(continuationSchema),
});
const continuationRequest = z.strictObject({
  key: operationKey,
  target: workflowSubmissionSchema,
  input_map: z.record(z.string(), z.string().max(2000)).default({}),
});
export const workflowAmendmentSchema = z.strictObject({
  key: operationKey,
  expected_revision: z.int().positive(),
  workflow: jsonObject,
  authoring: jsonObject.optional(),
});
export const workflowEditSchema = z.strictObject({
  key: operationKey,
  authoring: jsonObject.optional(),
  groups: z.record(z.string(), z.array(z.string())).optional(),
  identities: z.record(z.string(), z.string()).optional(),
});
const jobSchema = z.looseObject({
  id: jobId,
  state,
  sequence: z.int().positive(),
  submission: z.looseObject({
    key: operationKey,
    workflow: jsonObject,
    inputs: jsonObject,
    metadata: jsonObject,
  }),
  request_digest: z.string(),
  engine_digest: z.string(),
  attempt_id: z.string().nullable(),
  created_at: z.int().nonnegative(),
  updated_at: z.int().nonnegative(),
  cancel_requested: z.boolean(),
  result: runnerJson,
  error: runnerJson,
});
const submitReceipt = z.looseObject({ job: jobSchema, replayed: z.boolean() });
const health = z.looseObject({
  service: z.literal("runner"),
  version: z.string(),
  protocol: z.literal(1),
  engine_digest: z.string(),
  workers: z.int().nonnegative(),
  capabilities: jsonObject,
});
const page = z.strictObject({
  after: z.int().nonnegative().default(0),
  limit: z.int().min(1).max(500).default(100),
});
const eventPage = z.looseObject({
  events: z.array(
    z.looseObject({
      sequence: z.int().positive(),
      job_id: jobId,
      recorded_at: z.int().nonnegative(),
      kind: z.string(),
      data: runnerJson,
    }),
  ),
  state,
  next_after: z.int().nonnegative(),
  has_more: z.boolean(),
});
const result = z.looseObject({
  id: jobId,
  state,
  result: runnerJson,
  error: runnerJson,
});

type Job = z.infer<typeof jobSchema>;
type OwnerRequest = Parameters<RunnerTransport>[0];
export type WorkflowJobReference = {
  schema: "aixand.workflow-job-ref/v1";
  operationId: string;
  key: string;
  route: string;
  jobId: string | null;
};

export type WorkflowRoute = {
  id: string;
  request: RunnerTransport;
  /** A dedicated scope can retain existing owner keys and cancellation tombstones. */
  preserveSubmissionKeys?: boolean;
};

export type WorkflowControlOptions = {
  scope: string;
  /** Trusted caller identity set by the execution host, never by a workflow tool request. */
  humanResponder?: string;
  journal: OperationJournal;
  route: WorkflowRoute;
  /** Resolve a retained route by identity when it differs from the current route. */
  retainedRoute?: (route: string) => WorkflowRoute | undefined;
  definitions?: Pick<WorkflowDefinitions, "resolve">;
};

const owner = "runner";
const kind = "workflow";

function parse<T>(schema: z.ZodType<T>, input: unknown): T {
  const value = schema.safeParse(input);
  if (!value.success)
    throw new RunnerError("Invalid workflow control request.", "request");
  return value.data;
}

function unpack<T>(schema: z.ZodType<T>, raw: unknown): T {
  const value = schema.safeParse(raw);
  if (!value.success)
    throw new RunnerError("Unexpected Runner response.", "runner_protocol");
  return value.data;
}

function reference(record: OperationRecord): WorkflowJobReference {
  return {
    schema: "aixand.workflow-job-ref/v1",
    operationId: record.id,
    key: record.key,
    route: record.route,
    jobId: record.externalId,
  };
}

function digest(value: unknown) {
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

function submissionDigest(submission: Omit<Job["submission"], "key">) {
  return digest({
    workflow: submission.workflow,
    inputs: submission.inputs,
    metadata: submission.metadata,
  });
}

/** A trusted host configures the caller scope, owner route, and definition registry. */
export class WorkflowControl {
  private readonly scope: string;

  constructor(private readonly options: WorkflowControlOptions) {
    this.scope = parse(operationScope, options.scope);
    parse(operationKey, options.route.id);
    if (options.humanResponder !== undefined)
      parse(approver, options.humanResponder);
  }

  async health() {
    return unpack(health, await this.options.route.request({ op: "health" }));
  }

  async submit(input: WorkflowSubmission) {
    const { key, ...payload } = await this.submission(input);
    const identity = this.identity(key);
    const record = this.options.journal.admit(
      identity,
      this.currentOwner(key),
      {
        digest: submissionDigest(payload),
      },
    );
    // A previous acceptance remains reachable, including when cancellation has settled it.
    if (record.externalId !== null || record.cancellationRequested) {
      const settled = await this.observe(record);
      if (settled.job) return { ...settled, job: settled.job, replayed: true };
      throw new RunnerError(
        "The submission key has been cancelled.",
        "cancelled",
      );
    }

    const request = this.route(record);
    let raw: unknown;
    try {
      raw = await request({
        op: "submit",
        submission: { ...payload, key: record.ownerKey },
      });
    } catch (error) {
      if (!(error instanceof RunnerTransportError)) throw error;
      const observed = await this.observe(record).catch(() => {
        throw error;
      });
      if (observed.job)
        return { ...observed, job: observed.job, replayed: true };
      throw error;
    }
    const { job, replayed } = unpack(submitReceipt, raw);
    return { reference: this.bind(record, job), job, replayed };
  }

  /** Observation can bind an authoritative receipt after a lost submit reply. */
  async lookup(key: string) {
    const record = this.options.journal.lookup(this.identity(key));
    return record ? this.observe(record) : null;
  }

  /** Adopt one accepted job from a trusted, workspace-private Runner route. */
  async adoptRetained(input: { key: string; jobId: string }) {
    const identity = this.identity(input.key);
    const expectedId = parse(jobId, input.jobId);
    const route = this.options.route;
    if (!route.preserveSubmissionKeys)
      throw new RunnerError(
        "Adoption requires a Runner route that preserves submission keys.",
        "unsupported",
      );
    const binding = this.currentOwner(identity.key);
    const previous = this.options.journal.lookup(identity);
    if (
      previous &&
      (previous.route !== binding.route || previous.ownerKey !== identity.key)
    )
      throw new RunnerError(
        "The key belongs to another Runner route.",
        "owner_conflict",
      );
    const job = unpack(
      jobSchema.nullable(),
      await route.request({ op: "lookup", key: identity.key }),
    );
    if (!job || job.id !== expectedId || job.submission.key !== identity.key)
      throw new RunnerError(
        "The Runner key and job ID do not match.",
        "not_found",
      );
    const record = this.options.journal.admit(identity, binding, {
      digest: submissionDigest(job.submission),
    });
    if (record.route !== binding.route || record.ownerKey !== identity.key)
      throw new RunnerError(
        "The key belongs to another Runner route.",
        "owner_conflict",
      );
    return { reference: this.bind(record, job), job };
  }

  get operationBinding() {
    return `runner:${digest([this.scope, this.options.route.id])}`;
  }

  operationChanges(after: number, limit: number) {
    return this.options.journal.changes(
      this.scope,
      kind,
      this.currentOwner(),
      after,
      limit,
      "workflow-continuation:",
    );
  }

  listOperations(input: z.input<typeof operationPageSchema> = {}) {
    const page = this.options.journal.list(
      this.scope,
      kind,
      this.currentOwner(),
      input,
    );
    return {
      nextAfter: page.nextAfter,
      operations: page.records.map(({ operation }) => ({
        reference: reference(operation),
        cancellationRequested: operation.cancellationRequested,
      })),
    };
  }

  /** Host adapters can look up handles returned by compatible Runner clients. */
  referenceForId(id: string) {
    const record = this.options.journal.lookupExternal(
      this.scope,
      kind,
      this.currentOwner(),
      parse(jobId, id),
    );
    return record ? reference(record) : null;
  }

  referenceForOwnerKey(key: string) {
    const record = this.options.journal.lookupOwnerKey(
      this.scope,
      kind,
      this.currentOwner(),
      parse(operationKey, key),
    );
    return record ? reference(record) : null;
  }

  async inspect(key: string) {
    return this.lookup(key);
  }

  async status(key: string) {
    const observation = await this.lookup(key);
    if (!observation) return null;
    const { reference, job, cancellationRequested } = observation;
    return {
      reference,
      state: job?.state ?? null,
      settled:
        job !== null && job.state !== "queued" && job.state !== "running",
      cancellationRequested:
        cancellationRequested || job?.cancel_requested === true,
    };
  }

  async events(key: string, options: z.input<typeof page> = {}) {
    const args = parse(page, options);
    const { record, id } = await this.accepted(key);
    const events = unpack(
      eventPage,
      await this.route(record)({ op: "events", id, ...args }),
    );
    if (events.events.some((event) => event.job_id !== id)) {
      throw new RunnerError(
        "Runner returned events for a different job.",
        "owner_conflict",
      );
    }
    return events;
  }

  async result(key: string) {
    const { record, id } = await this.accepted(key);
    const value = unpack(
      result,
      await this.route(record)({ op: "result", id }),
    );
    if (value.id !== id)
      throw new RunnerError(
        "Runner returned a different job result.",
        "owner_conflict",
      );
    return value;
  }

  async cancel(key: string) {
    const identity = this.identity(key);
    const existing = this.options.journal.lookup(identity);
    const record = this.options.journal.requestCancellation(
      identity,
      existing
        ? { owner, route: this.selectedRoute(existing).id }
        : this.currentOwner(key),
    );
    // Runner writes the tombstone and cancels any accepted job in one transaction.
    const job = unpack(
      jobSchema.nullable(),
      await this.route(record)({ op: "cancel_key", key: record.ownerKey }),
    );
    if (!job && record.externalId !== null) {
      throw new RunnerError(
        "The Runner route lost a bound job.",
        "owner_conflict",
      );
    }
    return { reference: job ? this.bind(record, job) : reference(record), job };
  }

  async plan(key: string) {
    return this.control(key, { op: "plan" });
  }

  async humanWaits(key: string, input: z.input<typeof page> = {}) {
    return unpack(
      waits,
      await this.control(key, { op: "human_waits", ...parse(page, input) }),
    );
  }

  async answerHumanWait(
    key: string,
    id: string,
    input: z.input<typeof answerFields>,
  ) {
    const responder = this.options.humanResponder;
    if (!responder)
      throw new RunnerError(
        "This host has no authorized workflow responder.",
        "responder",
      );
    return unpack(
      wait,
      await this.control(key, {
        op: "answer_human_wait",
        wait_id: parse(waitId, id),
        answer: { ...parse(answerFields, input), responder },
      }),
    );
  }

  async hold(key: string) {
    return this.control(key, { op: "hold" });
  }

  async release(key: string) {
    return this.control(key, { op: "release" });
  }

  async resume(key: string) {
    const { record, id } = await this.accepted(key);
    const job = unpack(
      jobSchema,
      await this.route(record)({ op: "resume", id }),
    );
    this.bind(record, job);
    return job;
  }

  async intervene(
    key: string,
    input: {
      operationId: string;
      jobId: string;
      action: JobControlAction;
      expectedAttemptId?: string;
    },
  ) {
    const receipt = await this.controlReceipt(key, input, true);
    if (!receipt)
      throw new RunnerError(
        "Runner returned no control receipt.",
        "owner_conflict",
      );
    return receipt;
  }

  async inspectIntervention(
    key: string,
    input: {
      operationId: string;
      jobId: string;
      action: JobControlAction;
      expectedAttemptId?: string;
    },
  ) {
    return this.controlReceipt(key, input, false);
  }

  private async controlReceipt(
    key: string,
    input: {
      operationId: string;
      jobId: string;
      action: JobControlAction;
      expectedAttemptId?: string;
    },
    dispatch: boolean,
  ) {
    const { record, id } = await this.accepted(key);
    if (id !== input.jobId)
      throw new RunnerError(
        "The control names a different job.",
        "owner_conflict",
      );
    const control = parse(jobControl, {
      operation_id: parse(operationKey, input.operationId),
      job_id: id,
      submission_key: record.ownerKey,
      action: input.action,
      expected_attempt_id: input.expectedAttemptId ?? null,
    });
    const receipt = unpack(
      jobControlReceipt.nullable(),
      await this.route(record)({
        op: dispatch ? "job_control" : "job_control_receipt",
        control,
      }),
    );
    if (
      receipt &&
      (Object.keys(control) as (keyof typeof control)[]).some(
        (field) => receipt.control[field] !== control[field],
      )
    )
      throw new RunnerError(
        "Runner returned a different control receipt.",
        "owner_conflict",
      );
    return receipt;
  }

  async amend(key: string, input: z.input<typeof workflowAmendmentSchema>) {
    const args = parse(workflowAmendmentSchema, input);
    return this.control(key, { op: "amend", ...args });
  }

  async continuations(key: string) {
    const { record, id } = await this.accepted(key);
    return this.readContinuations(record, id);
  }

  async inspectRetainedContinuation(operationId: string) {
    const route = this.currentOwner();
    const record = this.options.journal.lookupId(
      parse(operationKey, operationId),
      this.scope,
      route,
    );
    if (
      !record?.parentOperationId ||
      record.kind !== `workflow-continuation:${record.parentOperationId}`
    )
      return null;
    const parent = this.options.journal.lookupId(
      record.parentOperationId,
      this.scope,
      route,
    );
    if (!parent?.externalId || parent.kind !== kind)
      throw new RunnerError(
        "The recorded continuation parent is unavailable.",
        "owner_conflict",
      );
    const ownerKey = this.options.route.preserveSubmissionKeys
      ? record.key
      : record.ownerKey;
    const { continuations } = await this.readContinuations(
      parent,
      parent.externalId,
    );
    const continuation = continuations.find(
      (candidate) => candidate.key === ownerKey,
    );
    if (!continuation) {
      if (record.externalId)
        throw new RunnerError(
          "The bound Runner continuation is unavailable.",
          "owner_conflict",
        );
      return { record, parent, continuation: null };
    }
    if (
      continuation.parent_id !== parent.externalId ||
      (record.externalId && record.externalId !== continuation.id)
    )
      throw new RunnerError(
        "Runner returned a different continuation.",
        "owner_conflict",
      );
    const bound = this.options.journal.bind(
      record,
      route,
      record.ownerKey,
      continuation.id,
    );
    return { record: bound, parent, continuation };
  }

  async continue(
    parentKey: string,
    input: z.input<typeof continuationRequest>,
  ) {
    const { key, target, input_map } = parse(continuationRequest, input);
    const { id, record: parent } = await this.accepted(parentKey);
    const payload = await this.submission(target);
    const route = { owner: parent.owner, route: parent.route };
    const record = this.options.journal.admit(
      {
        scope: this.scope,
        kind: `workflow-continuation:${parent.id}`,
        key,
      },
      route,
      { digest: digest({ payload, input_map }), parentOperationId: parent.id },
    );
    const selected = this.selectedRoute(parent);
    const registrationKey = selected.preserveSubmissionKeys
      ? record.key
      : record.ownerKey;
    const observe = async () => {
      const list = await this.readContinuations(parent, id);
      return list.continuations.find((item) => item.key === registrationKey);
    };
    let continuation: z.infer<typeof continuationSchema> | undefined;
    if (record.externalId) {
      continuation = await observe();
    } else {
      try {
        continuation = unpack(
          continuationSchema,
          await selected.request({
            op: "continue",
            id,
            key: registrationKey,
            target: payload,
            input_map,
          }),
        );
      } catch (error) {
        if (!(error instanceof RunnerTransportError)) throw error;
        continuation = await observe().catch(() => {
          throw error;
        });
        if (!continuation) throw error;
      }
    }
    if (
      continuation?.parent_id !== id ||
      continuation.key !== registrationKey
    ) {
      throw new RunnerError(
        "Runner continuation does not match the recorded parent and key.",
        "owner_conflict",
      );
    }
    this.options.journal.bind(record, route, record.ownerKey, continuation.id);
    return { operationId: record.id, continuation };
  }

  async cancelContinuation(parentKey: string, id: string) {
    parse(jobId, id);
    const { record, id: parentId } = await this.accepted(parentKey);
    const { continuations } = await this.readContinuations(record, parentId);
    if (!continuations.some((item) => item.id === id)) {
      throw new RunnerError(
        "Unknown continuation for this parent.",
        "not_found",
      );
    }
    return unpack(
      continuationSchema,
      await this.route(record)({ op: "cancel_continuation", id }),
    );
  }

  async enableEdits(key: string, input: z.input<typeof workflowEditSchema>) {
    const args = parse(workflowEditSchema, input);
    return this.control(key, { op: "enable_edits", ...args });
  }

  private async readContinuations(record: OperationRecord, id: string) {
    const list = unpack(
      continuationsSchema,
      await this.route(record)({ op: "continuations", id }),
    );
    if (list.continuations.some((item) => item.parent_id !== id)) {
      throw new RunnerError(
        "Runner returned continuations for a different job.",
        "owner_conflict",
      );
    }
    return list;
  }

  private async submission(input: WorkflowSubmission) {
    const { key, inputs, metadata, ...source } = parse(
      workflowSubmissionSchema,
      input,
    );
    if ("reference" in source) {
      if (source.reference.scope !== this.scope) {
        throw new RunnerError(
          "The definition belongs to another scope.",
          "definition_scope",
        );
      }
      const definitions = this.options.definitions;
      if (!definitions) {
        throw new RunnerError(
          "Workflow definitions are unavailable.",
          "definition_unavailable",
        );
      }
      const resolved = await definitions.resolve(source.reference);
      if (digest(resolved.reference) !== digest(source.reference)) {
        throw new RunnerError(
          "The registry returned a different definition revision.",
          "definition_digest_mismatch",
        );
      }
      return {
        key,
        workflow: resolved.workflow,
        inputs,
        metadata: {
          ...metadata,
          "conductor.definition_ref": resolved.reference,
        },
      };
    }
    if (Object.hasOwn(metadata, "conductor.definition_ref")) {
      throw new RunnerError(
        "Use a published reference to select a definition.",
        "request",
      );
    }
    if (
      source.workflow.schema === "aixand.workflow-composition-prepared/v1" ||
      source.workflow.schema === "aixand.workflow-composition-prepared/v2" ||
      source.workflow.schema === "aixand.workflow-composition-prepared/v3"
    ) {
      const root = z
        .object({ scope: operationScope })
        .safeParse(source.workflow.root);
      if (!root.success || root.data.scope !== this.scope) {
        throw new RunnerError(
          "The prepared composition belongs to another scope.",
          "definition_scope",
        );
      }
    }
    return { key, workflow: source.workflow, inputs, metadata };
  }

  private async control(key: string, request: OwnerRequest) {
    const { record, id } = await this.accepted(key);
    return this.route(record)({ ...request, id });
  }

  private currentOwner(key?: string) {
    return {
      owner,
      route: this.options.route.id,
      ownerKey: this.options.route.preserveSubmissionKeys ? key : undefined,
    };
  }

  private route(record: OperationRecord) {
    return this.selectedRoute(record).request;
  }

  private selectedRoute(record: OperationRecord) {
    const route =
      record.route === this.options.route.id
        ? this.options.route
        : this.options.retainedRoute?.(record.route);
    if (record.owner !== owner || route?.id !== record.route) {
      throw new RunnerError(
        "The recorded Runner route is unavailable.",
        "runner_route_unavailable",
      );
    }
    return route;
  }

  private identity(key: string): OperationIdentity {
    return { scope: this.scope, kind, key: parse(operationKey, key) };
  }

  private bind(record: OperationRecord, job: Job) {
    if (
      job.submission.key !== record.ownerKey ||
      submissionDigest(job.submission) !== record.digest
    ) {
      throw new RunnerError(
        "Runner job does not match the recorded submission.",
        "owner_conflict",
      );
    }
    return reference(
      this.options.journal.bind(
        record,
        { owner: record.owner, route: record.route },
        record.ownerKey,
        job.id,
      ),
    );
  }

  private async observe(record: OperationRecord) {
    const raw = await this.route(record)({
      op: "lookup",
      key: record.ownerKey,
    });
    const job = unpack(jobSchema.nullable(), raw);
    if (!job && record.externalId !== null) {
      throw new RunnerError(
        "The Runner route lost a bound job.",
        "owner_conflict",
      );
    }
    const jobReference = job ? this.bind(record, job) : reference(record);
    const current = this.options.journal.lookup(record);
    return {
      reference: jobReference,
      job,
      cancellationRequested: current?.cancellationRequested ?? false,
    };
  }

  private async accepted(key: string) {
    const record = this.options.journal.lookup(this.identity(key));
    if (!record)
      throw new RunnerError("No operation has that key.", "not_found");
    const id =
      record.externalId ?? (await this.observe(record)).reference.jobId;
    if (!id)
      throw new RunnerError(
        "Runner has not accepted that operation.",
        "not_found",
      );
    return { record: { ...record, externalId: id }, id };
  }
}
