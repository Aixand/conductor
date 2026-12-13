import {
  canonicalDigest,
  installOperationFeed,
  openPrivateDatabase,
  operationKey,
  operationScope,
  readOperationFeed,
} from "@conductor/operations";
import { z } from "zod";
import {
  type AutomationEvent,
  type AutomationEventRuleState,
  AutomationEvents,
  type AutomationSource,
  automationEventPage,
  automationEventRule,
} from "./events.js";
import {
  AutomationError,
  type AutomationJson,
  type AutomationOccurrence,
  AutomationScheduler,
  automationTargetSchema,
  scheduleConcurrency,
  timerTiming,
} from "./scheduler.js";

const definition = z.strictObject({
  key: operationKey,
  timing: timerTiming.optional(),
  event: automationEventRule.optional(),
  target: automationTargetSchema,
  concurrency: scheduleConcurrency.optional(),
});
export const createAutomationSchema = definition.refine(
  ({ timing, event }) => timing !== undefined || event !== undefined,
  "Specify a timer or event trigger.",
);
export const reviseAutomationSchema = definition
  .omit({ key: true })
  .partial()
  .extend({
    id: z.uuid(),
    expectedRevision: z.int().positive(),
    timing: timerTiming.nullable().optional(),
    event: automationEventRule.nullable().optional(),
  })
  .refine(
    ({ timing, event, target, concurrency }) =>
      timing !== undefined ||
      event !== undefined ||
      target !== undefined ||
      concurrency !== undefined,
    "Specify automation settings to change.",
  );

export type AutomationTargetSpec = z.output<typeof automationTargetSchema>;
export type AutomationInvocation = {
  key: string;
  scope: string;
  scheduleId: string;
  occurrenceId: string;
  revision: number;
  dueAt: number;
  target: AutomationTargetSpec;
  event?: AutomationEvent;
};

export type AutomationObservation =
  | { state: "absent" }
  | { state: "active" | "settled"; receipt: AutomationJson }
  | { state: "uncertain" | "rejected"; detail: string };

/** An owner accepts and inspects the stable invocation key in its own scope. */
export type AutomationTarget = {
  validate(target: AutomationTargetSpec): AutomationTargetSpec;
  inspect(invocation: AutomationInvocation): Promise<AutomationObservation>;
  admit(invocation: AutomationInvocation): Promise<AutomationObservation>;
};

function publicOccurrence({
  lease: _lease,
  leaseUntil: _leaseUntil,
  ...record
}: AutomationOccurrence) {
  return record;
}

function errorCode(error: unknown) {
  return error instanceof Error &&
    "code" in error &&
    typeof error.code === "string"
    ? error.code
    : "owner_unavailable";
}

export class AutomationService {
  private readonly scheduler;
  private readonly events;
  private readonly sqlite;
  private readonly scope;
  private readonly now;
  private readonly leaseMs;
  private readonly pollMs;

  constructor(
    private readonly options: {
      directory: string;
      scope: string;
      targets: Readonly<Record<string, AutomationTarget>>;
      sources?: Readonly<Record<string, AutomationSource>>;
      targetLimits?: Readonly<Record<string, number>>;
      now?: () => number;
      leaseMs?: number;
      pollMs?: number;
    },
  ) {
    this.scope = operationScope.parse(options.scope);
    this.now = options.now ?? Date.now;
    this.leaseMs = z
      .int()
      .positive()
      .parse(options.leaseMs ?? 30_000);
    this.pollMs = z
      .int()
      .positive()
      .parse(options.pollMs ?? 1_000);
    this.sqlite = openPrivateDatabase(options.directory, "automation.sqlite3");
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite.pragma("foreign_keys = ON");
      this.scheduler = new AutomationScheduler(
        this.sqlite,
        this.scope,
        this.now,
        options.targetLimits,
      );
      this.events = new AutomationEvents(
        this.sqlite,
        this.scope,
        this.scheduler,
      );
      this.sqlite
        .transaction(() => {
          installOperationFeed(this.sqlite, "automation_schedules", {
            scope: "NEW.scope",
            route: "'automation'",
            kind: "'schedule'",
            key: "NEW.id",
            evidence: `json_object('id', NEW.id, 'revision', NEW.revision, 'enabled', NEW.enabled,
            'requestKey', NEW.request_key, 'cancelled', NEW.cancelled, 'nextDue', NEW.next_due,
            'target', json_object('kind', json_extract(NEW.target, '$.kind'),
              'reference', json_extract(NEW.target, '$.reference'), 'route', json_extract(NEW.target, '$.route')))`,
          });
          installOperationFeed(this.sqlite, "automation_occurrences", {
            scope: "NEW.scope",
            route: "'automation'",
            kind: "'occurrence'",
            key: "NEW.id",
            evidence: `json_object('id', NEW.id, 'scheduleId', NEW.schedule_id, 'state', NEW.state,
            'ownerState', NEW.owner_state, 'revision', NEW.revision, 'detail', NEW.detail,
            'target', json_object('kind', json_extract(NEW.target, '$.kind'),
              'reference', json_extract(NEW.target, '$.reference'), 'route', json_extract(NEW.target, '$.route')),
            'receipt', CASE WHEN NEW.receipt IS NOT NULL AND NEW.receipt <> 'null' THEN
              json_object('operationId', json_extract(NEW.receipt, '$.operationId'),
                'conversationId', json_extract(NEW.receipt, '$.conversationId'),
                'monitorId', json_extract(NEW.receipt, '$.monitorId'),
                'occurrenceId', json_extract(NEW.receipt, '$.occurrenceId'),
                'reference', json_extract(NEW.receipt, '$.reference')) END)`,
          });
        })
        .immediate();
    } catch (error) {
      this.sqlite.close();
      throw error;
    }
  }

  close() {
    this.sqlite.close();
  }

  get operationBinding() {
    return `automation:${canonicalDigest(this.scope)}`;
  }

  operationChanges(
    kind: "schedule" | "occurrence",
    after: number,
    limit: number,
  ) {
    return readOperationFeed(
      this.sqlite,
      { scope: this.scope, id: "automation", kinds: [kind] },
      after,
      limit,
    );
  }

  inspectOccurrence(id: string) {
    const row = this.scheduler.scopedOccurrence(z.uuid().parse(id));
    return row
      ? { ...publicOccurrence(row), ...this.events.snapshot(row.id) }
      : null;
  }

  create(input: z.input<typeof createAutomationSchema>) {
    const { event, ...spec } = createAutomationSchema.parse(input);
    const target = this.bind(spec.target);
    const rule = event
      ? { ...event, source: this.bindSource(event.source) }
      : null;
    return this.sqlite
      .transaction(() => {
        const schedule = this.scheduler.create({
          ...spec,
          target,
          requestContext: rule ?? undefined,
        });
        this.events.initial(schedule.id, spec.timing !== undefined, rule);
        return schedule;
      })
      .immediate();
  }

  revise(input: z.input<typeof reviseAutomationSchema>) {
    const { id, expectedRevision, target, event, timing, concurrency } =
      reviseAutomationSchema.parse(input);
    const selected = target && this.bind(target);
    const rule = event
      ? { ...event, source: this.bindSource(event.source) }
      : event;
    return this.sqlite
      .transaction(() => {
        const previous = this.events.configuration(id);
        const timed =
          timing === undefined ? (previous?.timed ?? true) : timing !== null;
        const nextRule = rule === undefined ? (previous?.rule ?? null) : rule;
        if (!timed && !nextRule)
          throw new AutomationError(
            "trigger_required",
            "Keep at least one timer or event trigger.",
          );
        const schedule = this.scheduler.revise(id, expectedRevision, {
          timing,
          target: selected,
          concurrency,
        });
        if (schedule) this.events.revise(id, timed, nextRule);
        return schedule;
      })
      .immediate();
  }

  setEnabled(id: string, expectedRevision: number, enabled: boolean) {
    return this.scheduler.setEnabled(
      z.uuid().parse(id),
      expectedRevision,
      z.boolean().parse(enabled),
    );
  }

  cancel(id: string, expectedRevision: number) {
    return this.scheduler.cancel(z.uuid().parse(id), expectedRevision);
  }

  list(after?: string, limit?: number) {
    return this.scheduler.list(after, limit);
  }

  inspect(id: string, after?: number, limit?: number) {
    const schedule = this.scheduler.inspect(z.uuid().parse(id));
    const config = schedule && this.events.configuration(id);
    return schedule
      ? {
          schedule,
          event: config?.rule ?? null,
          sourceDetail: config?.detail ?? null,
          sourceCheckpoint: config?.checkpoint ?? null,
          occurrences: this.scheduler.history(id, after, limit).map((row) => ({
            ...publicOccurrence(row),
            ...this.events.snapshot(row.id),
          })),
        }
      : null;
  }

  async tick(limit = 8) {
    const count = z.int().min(1).max(32).parse(limit);
    for (const { id } of this.scheduler.due()) this.scheduler.take(id);
    await Promise.all(
      this.events
        .due(this.now(), count)
        .map((record) => this.pollEvent(record)),
    );
    const claimed: AutomationOccurrence[] = [];
    for (let index = 0; index < count; index++) {
      const row = this.scheduler.claim(this.leaseMs);
      if (!row) break;
      claimed.push(row);
    }
    await Promise.all(claimed.map((row) => this.advance(row)));
    return claimed.length;
  }

  private source(kind: string) {
    const sources = this.options.sources;
    const source =
      sources && Object.hasOwn(sources, kind) ? sources[kind] : undefined;
    if (!source)
      throw new AutomationError(
        "source_unavailable",
        "The scheduler has no authorized route for this event source.",
      );
    return source;
  }

  private bindSource(source: AutomationTargetSpec) {
    const normalized = automationTargetSchema.parse(
      this.source(source.kind).validate(source),
    );
    if (
      !normalized.route ||
      normalized.kind !== source.kind ||
      normalized.reference !== source.reference
    )
      throw new AutomationError(
        "source_binding",
        "The event source must bind the requested identity to an authorized route.",
      );
    return normalized;
  }

  private async pollEvent(record: AutomationEventRuleState) {
    const schedule = this.scheduler.inspect(record.scheduleId);
    const source = record.rule?.source;
    if (!schedule?.enabled || !source) return;
    try {
      if (this.bindSource(source).route !== source.route)
        throw new AutomationError(
          "owner_changed",
          "The retained event rule belongs to another source route.",
        );
      const page = automationEventPage.parse(
        await this.source(source.kind).observe(source, record.checkpoint),
      );
      this.events.commit(schedule, record, this.now() + this.pollMs, page);
    } catch (error) {
      this.events.commit(
        schedule,
        record,
        this.now() + this.pollMs,
        undefined,
        errorCode(error),
      );
    }
  }

  private owner(kind: string) {
    const target = Object.hasOwn(this.options.targets, kind)
      ? this.options.targets[kind]
      : undefined;
    if (!target)
      throw new AutomationError(
        "target_unavailable",
        "The scheduler has no authorized route for this target.",
      );
    return target;
  }

  private bind(target: AutomationTargetSpec) {
    const normalized = automationTargetSchema.parse(
      this.owner(target.kind).validate(target),
    );
    if (
      normalized.kind !== target.kind ||
      normalized.reference !== target.reference ||
      !normalized.route
    )
      throw new AutomationError(
        "target_binding",
        "The target owner must bind the requested identity to an authorized route.",
      );
    return normalized;
  }

  private async advance(row: AutomationOccurrence) {
    if (!row.lease) return;
    const lease = row.lease;
    const invocation = {
      key: `automation:${row.id}`,
      scope: this.scope,
      scheduleId: row.scheduleId,
      occurrenceId: row.id,
      revision: row.revision,
      dueAt: row.dueAt,
      target: row.target,
      event: this.events.snapshot(row.id)?.event,
    };
    let began = row.state !== "pending";
    try {
      const owner = this.owner(row.target.kind);
      if (this.bind(row.target).route !== row.target.route)
        throw new AutomationError(
          "owner_changed",
          "The retained occurrence belongs to another target route.",
        );
      let observed = await owner.inspect(invocation);
      if (observed.state === "absent" && row.state !== "admitted") {
        if (!this.scheduler.begin(row.id, lease, this.now() + this.pollMs))
          return;
        began = true;
        observed = await owner.admit(invocation);
      }
      if (observed.state === "active" || observed.state === "settled") {
        this.scheduler.finishClaim(row.id, lease, {
          state: "admitted",
          ownerState: observed.state,
          receipt: observed.receipt,
          detail: null,
          retryAt: this.now() + this.pollMs,
        });
      } else if (observed.state === "rejected" && row.state !== "admitted") {
        this.scheduler.finishClaim(row.id, lease, {
          state: "failed",
          detail: observed.detail,
        });
      } else {
        this.retainForRetry(
          row,
          lease,
          began,
          "detail" in observed ? observed.detail : "owner_receipt_missing",
        );
      }
    } catch (error) {
      this.retainForRetry(row, lease, began, errorCode(error));
    }
  }

  private retainForRetry(
    row: AutomationOccurrence,
    lease: string,
    began: boolean,
    detail: string,
  ) {
    this.scheduler.finishClaim(row.id, lease, {
      state:
        row.state === "admitted" ? "admitted" : began ? "uncertain" : "pending",
      detail,
      retryAt: this.now() + this.pollMs,
    });
  }
}
