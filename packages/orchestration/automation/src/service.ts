import { randomUUID } from "node:crypto";
import {
  automationOriginSchema,
  canonicalDigest,
  installOperationFeed,
  maxAutomationLineage,
  openPrivateDatabase,
  operationKey,
  operationScope,
  readOperationFeed,
} from "@conductor/operations";
import {
  authorizeReviewedOperation,
  authorizeScopedRead,
  automationBudgetThreshold,
  type GovernedOperation,
  type OperationPolicy,
  type RunIncidentKind,
  runIncidentKind,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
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
  type AdmissionAttempt,
  AutomationError,
  type AutomationJson,
  type AutomationOccurrence,
  type AutomationSchedule,
  AutomationScheduler,
  admissionTimeoutSeconds,
  automationTargetSchema,
  failureThreshold,
  inActiveWindow,
  isAdmissionRetirementReason,
  type RetainedBudgetThreshold,
  scheduleActiveWindow,
  scheduleConcurrency,
  timerTiming,
} from "./scheduler.js";

const definition = z.strictObject({
  key: operationKey,
  timing: timerTiming.optional(),
  event: automationEventRule.optional(),
  target: automationTargetSchema,
  concurrency: scheduleConcurrency.optional(),
  activeWindow: scheduleActiveWindow.optional(),
  admissionTimeoutSeconds: admissionTimeoutSeconds.optional(),
  failureThreshold: failureThreshold.optional(),
  suspendOnIncident: runIncidentKind.optional(),
  suspendOnBudget: automationBudgetThreshold.optional(),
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
    activeWindow: scheduleActiveWindow.nullable().optional(),
    admissionTimeoutSeconds: admissionTimeoutSeconds.nullable().optional(),
    failureThreshold: failureThreshold.nullable().optional(),
    suspendOnIncident: runIncidentKind.nullable().optional(),
    suspendOnBudget: automationBudgetThreshold.nullable().optional(),
  })
  .refine(
    ({
      timing,
      event,
      target,
      concurrency,
      activeWindow,
      admissionTimeoutSeconds,
      failureThreshold,
      suspendOnIncident,
      suspendOnBudget,
    }) =>
      timing !== undefined ||
      event !== undefined ||
      target !== undefined ||
      concurrency !== undefined ||
      activeWindow !== undefined ||
      admissionTimeoutSeconds !== undefined ||
      failureThreshold !== undefined ||
      suspendOnIncident !== undefined ||
      suspendOnBudget !== undefined,
    "Specify automation settings to change.",
  );

export type AutomationTargetSpec = z.output<typeof automationTargetSchema>;
type EventRule = z.output<typeof automationEventRule>;

function eventFacts(rule: EventRule | null | undefined) {
  return {
    event_source_kind: rule?.source.kind ?? null,
    event_source_route: rule?.source.route ?? null,
    event_source_reference: rule?.source.reference ?? null,
    event_source_digest: rule ? canonicalDigest(rule.source) : null,
    event_filter_count: rule?.where.length ?? 0,
    event_filter_digest: rule ? canonicalDigest(rule.where) : null,
  };
}

// Conditions are conjunctive. A new rule on the same bound source cannot
// widen the match set if it still requires every original condition.
function eventMayExpand(
  previous: EventRule | null | undefined,
  next: EventRule | null | undefined,
) {
  if (!next) return false;
  if (
    !previous ||
    canonicalDigest(next.source) !== canonicalDigest(previous.source)
  )
    return true;
  const retained = new Set(next.where.map(canonicalDigest));
  return previous.where.some(
    (clause) => !retained.has(canonicalDigest(clause)),
  );
}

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

export function automationOrigin({
  scope,
  scheduleId,
  occurrenceId,
  revision,
  event,
}: Pick<
  AutomationInvocation,
  "scope" | "scheduleId" | "occurrenceId" | "revision" | "event"
>) {
  return automationOriginSchema.parse({
    scope,
    scheduleId,
    occurrenceId,
    revision,
    lineage: [...(event?.lineage ?? []), scheduleId].slice(
      -maxAutomationLineage,
    ),
  });
}

export type AutomationObservation =
  | { state: "absent" }
  | { state: "active"; receipt: AutomationJson }
  | {
      state: "settled";
      receipt: AutomationJson;
      outcome?: "failed" | "ignored";
    }
  | { state: "uncertain"; detail: string; receipt?: AutomationJson }
  | {
      state: "rejected";
      detail: string;
      outcome?: "ignored";
      admissionDeadline?: number;
    };
export type AutomationDispatchAuthority = {
  admit(): boolean;
  startAuthorityId?: string;
  admissionDeadline?: number;
  checkBudgetBeforeHandoff?(): Promise<void>;
  checkSourceBeforeHandoff?(): Promise<boolean>;
};

export type AutomationRunIncident = {
  id: string;
  runDecisionId: string;
  costOverrun?: { authorized: string; observed: string; currency?: string };
  work?: {
    attemptId: string;
    workItemId: string;
    jobId: string;
    route: string;
  };
};

type RunIncidentObservations = {
  incidents: AutomationRunIncident[];
  complete: boolean;
};
type IncidentAuthorization = {
  id: string;
  operationKey: string | null;
  approvalId: string | null;
  policyIdentity: string | null;
};

/** An owner accepts and inspects the stable invocation key in its own scope. */
export type AutomationTarget = {
  validate(target: AutomationTargetSpec): AutomationTargetSpec;
  workflowDigest?(target: AutomationTargetSpec): string | null;
  conversationTemplate?(
    target: AutomationTargetSpec,
  ): Record<string, string> | undefined;
  conversationHandoff?(
    invocation: AutomationInvocation,
  ): Record<string, string> | undefined;
  inspect(
    invocation: AutomationInvocation,
    admissionDeadline?: number,
    budgetGuarded?: boolean,
  ): Promise<AutomationObservation>;
  admit(
    invocation: AutomationInvocation,
    authority?: AutomationDispatchAuthority,
  ): Promise<AutomationObservation>;
  revokeUnsubmitted?(
    invocation: AutomationInvocation,
  ): Promise<AutomationObservation>;
  expireUnsubmitted?(
    invocation: AutomationInvocation,
  ): Promise<AutomationObservation>;
  settleUnsubmittedBudgetHandoff?(
    invocation: AutomationInvocation,
  ): Promise<AutomationObservation>;
  settleUnsubmittedIncidentHandoff?(
    invocation: AutomationInvocation,
  ): Promise<AutomationObservation>;
  withdrawPendingBudget?(invocation: AutomationInvocation): Promise<void>;
  inspectRunIncident?(
    invocation: AutomationInvocation,
    receipt: AutomationJson,
    kind: RunIncidentKind,
  ): Promise<AutomationRunIncident | null>;
  supportsRunIncidents?(target: AutomationTargetSpec): boolean;
  inspectRunIncidents?(
    invocation: AutomationInvocation,
    receipt: AutomationJson,
    kind: RunIncidentKind,
  ): Promise<RunIncidentObservations | AutomationRunIncident[]>;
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
      policy?: OperationPolicy;
      accessPolicy?: OperationPolicy;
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
          this.sqlite.exec(`CREATE TABLE IF NOT EXISTS automation_policy_decisions (
            occurrence_id TEXT PRIMARY KEY, decision_id TEXT NOT NULL
          );
          CREATE TABLE IF NOT EXISTS automation_dispatch_reviews (
            occurrence_id TEXT PRIMARY KEY REFERENCES automation_occurrences(id) ON DELETE CASCADE,
            intent_digest TEXT NOT NULL, approval_id TEXT NOT NULL
          );
          CREATE TABLE IF NOT EXISTS automation_incident_reviews (
            occurrence_id TEXT NOT NULL REFERENCES automation_occurrences(id) ON DELETE CASCADE,
            intent_digest TEXT NOT NULL, approval_id TEXT NOT NULL,
            PRIMARY KEY (occurrence_id, intent_digest)
          );
          CREATE TABLE IF NOT EXISTS automation_incident_authorizations (
            id TEXT PRIMARY KEY, occurrence_id TEXT NOT NULL REFERENCES automation_occurrences(id) ON DELETE CASCADE,
            intent_digest TEXT NOT NULL, operation_key TEXT, approval_id TEXT, policy_identity TEXT,
            retiring INTEGER NOT NULL DEFAULT 0, retry_at INTEGER NOT NULL DEFAULT 0
          );
          CREATE UNIQUE INDEX IF NOT EXISTS automation_incident_live_authorization
            ON automation_incident_authorizations(occurrence_id, intent_digest) WHERE retiring = 0;
          INSERT OR IGNORE INTO automation_incident_authorizations(id, occurrence_id, intent_digest, approval_id)
            SELECT 'legacy:' || approval_id, occurrence_id, intent_digest, approval_id FROM automation_incident_reviews;
          DELETE FROM automation_incident_reviews;
          CREATE TABLE IF NOT EXISTS automation_capacity_claims (
            occurrence_id TEXT PRIMARY KEY REFERENCES automation_occurrences(id) ON DELETE CASCADE,
            policy_identity TEXT NOT NULL, decision_id TEXT NOT NULL,
            settling INTEGER NOT NULL DEFAULT 0
          );
          CREATE TRIGGER IF NOT EXISTS automation_capacity_settlement
          AFTER UPDATE OF state, owner_state, detail ON automation_occurrences
          WHEN (NEW.state IN ('failed', 'skipped') AND NEW.detail IS NOT 'automation_budget_handoff_cleanup')
            OR (NEW.state = 'admitted' AND NEW.owner_state = 'settled')
          BEGIN
            UPDATE automation_capacity_claims SET settling = 1 WHERE occurrence_id = NEW.id;
          END;
          INSERT OR IGNORE INTO automation_admission_attempts(occurrence_id)
          SELECT review.occurrence_id FROM automation_dispatch_reviews AS review
          JOIN automation_occurrences AS occurrence ON occurrence.id = review.occurrence_id
          WHERE occurrence.state IN ('pending', 'skipped', 'dispatching', 'uncertain');
          UPDATE automation_admission_attempts AS attempt SET retired = 1
          FROM automation_occurrences AS occurrence
          WHERE occurrence.id = attempt.occurrence_id AND attempt.retired = 0
            AND occurrence.state = 'skipped' AND occurrence.detail = 'automation_budget_handoff_closed';
          UPDATE automation_admission_attempts AS attempt SET retirement_reason = occurrence.detail
          FROM automation_occurrences AS occurrence
          WHERE occurrence.id = attempt.occurrence_id AND attempt.retired = 0
            AND attempt.retirement_reason IS NULL AND occurrence.state = 'skipped'
            AND occurrence.detail IN ('event_source_revoked', 'schedule_window_closed');
          CREATE TABLE IF NOT EXISTS automation_schedule_decisions (
            decision_id TEXT PRIMARY KEY NOT NULL, schedule_id TEXT NOT NULL REFERENCES automation_schedules(id),
            revision INTEGER NOT NULL, operation TEXT NOT NULL
          );
          CREATE INDEX IF NOT EXISTS automation_schedule_decisions_by_schedule ON automation_schedule_decisions(schedule_id, revision);
          CREATE TABLE IF NOT EXISTS automation_schedule_authorities (
            schedule_id TEXT NOT NULL REFERENCES automation_schedules(id), revision INTEGER NOT NULL,
            decision_id TEXT UNIQUE NOT NULL REFERENCES automation_schedule_decisions(decision_id),
            authority TEXT NOT NULL, PRIMARY KEY(schedule_id, revision)
          )`);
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
    if (!row) return null;
    const decision = this.sqlite
      .prepare<[string], { decision_id: string }>(
        "SELECT decision_id FROM automation_policy_decisions WHERE occurrence_id = ?",
      )
      .get(row.id);
    return {
      ...publicOccurrence(row),
      ...this.events.snapshot(row.id),
      ...(decision ? { policyDecisionId: decision.decision_id } : {}),
    };
  }

  occurrenceOrigin(id: string) {
    const row = this.scheduler.scopedOccurrence(z.uuid().parse(id));
    if (!row) return undefined;
    return automationOrigin({
      scope: this.scope,
      scheduleId: row.scheduleId,
      occurrenceId: row.id,
      revision: row.revision,
      event: this.events.snapshot(row.id)?.event,
    });
  }

  create(input: z.input<typeof createAutomationSchema>) {
    this.requireDirectAdministration();
    return this.saveCreation(this.prepareCreation(input));
  }

  private prepareCreation(input: z.input<typeof createAutomationSchema>) {
    const { event, suspendOnBudget, ...spec } =
      createAutomationSchema.parse(input);
    const target = this.bind(spec.target);
    this.requireIncidentOwner(target, spec.suspendOnIncident);
    const rule = event
      ? { ...event, source: this.bindSource(event.source) }
      : null;
    return {
      definition: {
        ...spec,
        ...(suspendOnBudget && {
          suspendOnBudget: this.bindBudgetThreshold(suspendOnBudget),
        }),
        target,
        requestContext: rule ?? undefined,
      },
      rule,
    };
  }

  private saveCreation(
    { definition, rule }: ReturnType<AutomationService["prepareCreation"]>,
    scheduleId?: string,
  ) {
    return this.sqlite
      .transaction(() => {
        // Another process may have committed this key during authorization.
        // Retry through the read path instead of attaching a second decision.
        if (
          (this.options.policy || this.options.accessPolicy) &&
          this.scheduler.replayCreation(definition)
        )
          throw new AutomationError(
            "conflict",
            "Retry the existing schedule using the original administrator.",
          );
        const schedule = this.scheduler.create(definition, scheduleId);
        if (
          scheduleId !== undefined
            ? schedule.id !== scheduleId
            : this.scheduleAuthority(schedule.id)
        )
          throw new AutomationError(
            "conflict",
            "Replay this schedule using the original administrator.",
          );
        this.events.initial(schedule.id, definition.timing !== undefined, rule);
        return schedule;
      })
      .immediate();
  }

  async createAuthorized(input: z.input<typeof createAutomationSchema>) {
    const draft = this.prepareCreation(input);
    const { definition, rule } = draft;
    // Budget thresholds bind the administrator, so even an identical
    // request can have a different digest for another caller. Check the
    // original principal before revealing whether a definition matches.
    const retainedId = this.scheduler.creationId(definition.key);
    if (retainedId) {
      const authority = this.scheduleAuthority(retainedId, 1);
      if (authority) {
        const policy = this.options.policy;
        if (
          !policy?.verifyDecisionPrincipal ||
          policy.automationAuthority !== authority.authority
        )
          throw new AutomationError(
            "policy_required",
            "Replay requires the original schedule administrator.",
          );
        await policy.verifyDecisionPrincipal(authority.decisionId, {
          operation: "automation.create",
          scope: this.scope,
          route: definition.target.route ?? "automation",
        });
      }
      const existing = this.scheduler.replayCreation(definition);
      if (existing?.id !== retainedId)
        throw new AutomationError(
          "conflict",
          "The schedule changed during replay.",
        );
      return this.releaseScheduleReplay(existing, "create");
    }
    const scheduleFacts = {
      ...(definition.activeWindow && {
        active_window: definition.activeWindow,
      }),
      ...(definition.admissionTimeoutSeconds !== undefined && {
        admission_timeout_seconds: definition.admissionTimeoutSeconds,
      }),
      ...(definition.timing?.missed && {
        missed_occurrences: definition.timing.missed,
      }),
      ...this.budgetFacts(definition.suspendOnBudget),
    };
    const decision = await this.authorizeAdministration(
      "create",
      definition.key,
      definition.target,
      definition,
      {
        concurrency: definition.concurrency ?? 1,
        ...scheduleFacts,
        ...(definition.failureThreshold === undefined
          ? {}
          : { failure_threshold: definition.failureThreshold }),
        ...(definition.suspendOnIncident === undefined
          ? {}
          : { suspend_on_incident: definition.suspendOnIncident }),
        timed: definition.timing !== undefined,
        interval_seconds: definition.timing?.intervalSeconds ?? null,
        due_at: definition.timing?.at ?? null,
        ...eventFacts(rule),
      },
    );
    return this.saveDecision("create", decision, () =>
      this.saveCreation(draft, decision.scheduleId),
    );
  }

  revise(input: z.input<typeof reviseAutomationSchema>) {
    this.requireDirectAdministration();
    if (this.scheduleAuthority(input.id))
      throw new AutomationError(
        "policy_required",
        "A protected schedule requires authorized revision.",
      );
    return this.saveRevision(this.prepareRevision(input));
  }

  private prepareRevision(input: z.input<typeof reviseAutomationSchema>) {
    const {
      id,
      expectedRevision,
      target,
      event,
      timing,
      concurrency,
      activeWindow,
      admissionTimeoutSeconds,
      failureThreshold,
      suspendOnIncident,
      suspendOnBudget,
    } = reviseAutomationSchema.parse(input);
    const selected = target && this.bind(target);
    const rule = event
      ? { ...event, source: this.bindSource(event.source) }
      : event;
    return {
      id,
      expectedRevision,
      target: selected,
      timing,
      concurrency,
      activeWindow,
      admissionTimeoutSeconds,
      failureThreshold,
      suspendOnIncident,
      suspendOnBudget: suspendOnBudget
        ? this.bindBudgetThreshold(suspendOnBudget)
        : suspendOnBudget,
      rule,
    };
  }

  private saveRevision({
    id,
    expectedRevision,
    target,
    timing,
    concurrency,
    activeWindow,
    admissionTimeoutSeconds,
    failureThreshold,
    suspendOnIncident,
    suspendOnBudget,
    rule,
  }: ReturnType<AutomationService["prepareRevision"]>) {
    return this.sqlite
      .transaction(() => {
        const retained = this.requireRevision(id, expectedRevision);
        if (retained.suspendOnBudget)
          this.budgetFacts(retained.suspendOnBudget);
        this.requireIncidentOwner(
          target ?? retained.target,
          suspendOnIncident === undefined
            ? retained.suspendOnIncident
            : suspendOnIncident,
        );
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
          target,
          concurrency,
          activeWindow,
          admissionTimeoutSeconds,
          failureThreshold,
          suspendOnIncident,
          suspendOnBudget,
        });
        if (schedule) this.events.revise(id, timed, nextRule);
        return schedule;
      })
      .immediate();
  }

  async reviseAuthorized(input: z.input<typeof reviseAutomationSchema>) {
    const revision = this.prepareRevision(input);
    const previous = this.requireRevision(
      revision.id,
      revision.expectedRevision,
    );
    if (previous.suspendOnBudget) this.budgetFacts(previous.suspendOnBudget);
    const previousEvent = this.events.configuration(previous.id);
    const rule =
      revision.rule === undefined ? previousEvent?.rule : revision.rule;
    const timed =
      revision.timing === undefined
        ? (previousEvent?.timed ?? true)
        : revision.timing !== null;
    if (!timed && !rule)
      throw new AutomationError(
        "trigger_required",
        "Keep at least one timer or event trigger.",
      );
    const activeWindow =
      revision.activeWindow === undefined
        ? previous.activeWindow
        : revision.activeWindow;
    const missed =
      revision.timing === undefined
        ? previous.missed
        : (revision.timing?.missed ?? null);
    const timeout =
      revision.admissionTimeoutSeconds === undefined
        ? previous.admissionTimeoutSeconds
        : revision.admissionTimeoutSeconds;
    const scheduleFacts = {
      ...((activeWindow !== null || revision.activeWindow === null) && {
        active_window: activeWindow,
      }),
      ...((missed !== null ||
        (previous.missed !== null && revision.timing !== undefined)) && {
        missed_occurrences: missed,
      }),
      ...((timeout !== null || revision.admissionTimeoutSeconds === null) && {
        admission_timeout_seconds: timeout,
      }),
      ...this.budgetFacts(
        revision.suspendOnBudget === undefined
          ? (previous.suspendOnBudget ?? undefined)
          : revision.suspendOnBudget,
      ),
    };
    const priorRule = previousEvent?.rule;
    // Replacing even an identical timer re-arms a spent one-shot. Treat a
    // changed existing window conservatively across zones and DST boundaries.
    const timerRearmed = revision.timing != null;
    const windowMayExpand =
      previous.activeWindow !== null &&
      canonicalDigest(previous.activeWindow) !== canonicalDigest(activeWindow);
    const eventExpanded = eventMayExpand(priorRule, rule);
    const decision = await this.authorizeAdministration(
      "revise",
      this.adminKey(previous.id, previous.revision, "revise"),
      revision.target ?? previous.target,
      [previous.target, previousEvent?.rule, revision],
      {
        schedule_id: previous.id,
        expected_revision: previous.revision,
        concurrency: revision.concurrency ?? previous.concurrency,
        ...scheduleFacts,
        ...(revision.failureThreshold === undefined &&
        previous.failureThreshold === null
          ? {}
          : {
              failure_threshold:
                revision.failureThreshold === undefined
                  ? previous.failureThreshold
                  : revision.failureThreshold,
            }),
        ...(revision.suspendOnIncident === undefined &&
        previous.suspendOnIncident === null
          ? {}
          : {
              suspend_on_incident:
                revision.suspendOnIncident === undefined
                  ? previous.suspendOnIncident
                  : revision.suspendOnIncident,
            }),
        timed,
        interval_seconds:
          revision.timing === undefined
            ? previous.intervalMs === null
              ? null
              : previous.intervalMs / 1000
            : (revision.timing?.intervalSeconds ?? null),
        due_at:
          revision.timing === undefined
            ? timed
              ? previous.firstDue
              : null
            : (revision.timing?.at ?? null),
        ...eventFacts(rule),
        previous_target_kind: previous.target.kind,
        previous_target_reference: previous.target.reference,
        previous_target_route: previous.target.route ?? null,
        previous_target_digest: canonicalDigest(previous.target),
        previous_workflow_digest: this.workflowDigest(previous.target),
        target_changed:
          revision.target !== undefined &&
          canonicalDigest(previous.target) !== canonicalDigest(revision.target),
        previous_event: eventFacts(priorRule),
        previous_timed: previousEvent?.timed ?? true,
        previous_interval_seconds:
          previous.intervalMs === null ? null : previous.intervalMs / 1000,
        previous_active_window: previous.activeWindow,
        previous_concurrency: previous.concurrency,
        timer_rearmed: timerRearmed,
        window_may_expand: windowMayExpand,
        event_may_expand: eventExpanded,
        trigger_may_expand: timerRearmed || windowMayExpand || eventExpanded,
        concurrency_increased:
          (revision.concurrency ?? previous.concurrency) > previous.concurrency,
        // A new revision starts a new failure streak and stops attributing
        // prior-revision incidents to the current schedule.
        safeguards_changed:
          previous.failureThreshold !== null ||
          previous.suspendOnIncident !== null ||
          revision.failureThreshold !== undefined ||
          revision.suspendOnIncident !== undefined ||
          revision.suspendOnBudget !== undefined ||
          revision.admissionTimeoutSeconds !== undefined,
      },
    );
    const revised = this.saveDecision("revise", decision, () =>
      this.saveRevision(revision),
    );
    await this.retireIncidentReviews(16, revision.id);
    return revised;
  }

  setEnabled(id: string, expectedRevision: number, enabled: boolean) {
    this.requireDirectAdministration();
    if (
      enabled &&
      (this.requireRevision(id, expectedRevision).suspendOnBudget ||
        this.scheduleAuthority(id))
    )
      throw new AutomationError(
        "policy_required",
        "A protected schedule requires authorized re-enablement.",
      );
    return this.scheduler.setEnabled(
      z.uuid().parse(id),
      expectedRevision,
      z.boolean().parse(enabled),
    );
  }

  async setEnabledAuthorized(
    id: string,
    expectedRevision: number,
    enabled: boolean,
  ) {
    const changed = await this.changeAuthorized(
      z.boolean().parse(enabled) ? "enable" : "disable",
      id,
      expectedRevision,
      () => this.scheduler.setEnabled(id, expectedRevision, enabled),
    );
    if (!enabled) await this.retireScheduleAdmissions(id);
    else await this.retireIncidentReviews(16, id);
    return changed;
  }

  cancel(id: string, expectedRevision: number) {
    this.requireDirectAdministration();
    return this.scheduler.cancel(z.uuid().parse(id), expectedRevision);
  }

  async cancelAuthorized(id: string, expectedRevision: number) {
    const cancelled = await this.changeAuthorized(
      "cancel",
      id,
      expectedRevision,
      () => this.scheduler.cancel(id, expectedRevision),
    );
    await this.retireScheduleAdmissions(id);
    return cancelled;
  }

  private async retireScheduleAdmissions(id: string) {
    const claimed: AutomationOccurrence[] = [];
    for (let index = 0; index < 16; index++) {
      const row = this.scheduler.claim(this.leaseMs, id);
      if (!row) break;
      claimed.push(row);
    }
    await Promise.all(claimed.map((row) => this.advance(row)));
    await this.retireIncidentReviews(16, id);
  }

  private requireDirectAdministration() {
    if (this.options.policy)
      throw new AutomationError(
        "policy_required",
        "Use authorized schedule administration for this host.",
      );
  }

  private bindBudgetThreshold(
    threshold: z.output<typeof automationBudgetThreshold>,
  ): RetainedBudgetThreshold {
    const policy = this.options.policy;
    if (!policy?.enforcementIdentity || !policy.enforcementProject)
      throw new AutomationError(
        "policy_required",
        "A project budget threshold requires Sentinel enforcement.",
      );
    return {
      projectId: policy.enforcementProject,
      authority: policy.enforcementIdentity,
      threshold,
    };
  }

  private budgetFacts(
    binding?: RetainedBudgetThreshold | null,
    scheduleAuthority?: string,
  ): NonNullable<GovernedOperation["context"]> {
    if (binding === undefined) return {};
    if (binding === null) return { project_budget_threshold: null };
    const current = this.bindBudgetThreshold(binding.threshold);
    if (
      (current.authority !== binding.authority &&
        (!scheduleAuthority ||
          scheduleAuthority !== this.options.policy?.automationAuthority)) ||
      current.projectId !== binding.projectId
    )
      throw new AutomationError(
        "policy_unavailable",
        "The schedule belongs to a different Sentinel budget authority.",
      );
    return {
      project_budget_threshold: {
        project_id: binding.projectId,
        ...binding.threshold,
      },
    };
  }

  private requireRevision(id: string, revision: number) {
    const schedule = this.scheduler.inspect(z.uuid().parse(id));
    if (!schedule)
      throw new AutomationError(
        "not_found",
        "No schedule in this scope has that ID.",
      );
    if (schedule.revision !== z.int().positive().parse(revision))
      throw new AutomationError(
        "revision_conflict",
        "The schedule revision has changed.",
      );
    return schedule;
  }

  private adminKey(id: string, revision: number, command: string) {
    return `automation-admin:${canonicalDigest([id, revision, command])}`;
  }

  private async changeAuthorized(
    command: "enable" | "disable" | "cancel",
    id: string,
    expected: number,
    action: () => AutomationSchedule | null,
  ) {
    const schedule = this.requireRevision(id, expected);
    if (
      (command === "cancel" && schedule.cancelled) ||
      (!schedule.cancelled &&
        command !== "cancel" &&
        (command === "enable") === schedule.enabled)
    )
      return this.releaseScheduleReplay(schedule, command);
    if (schedule.cancelled)
      throw new AutomationError(
        "cancelled",
        "This schedule has been cancelled.",
      );
    const suspension =
      command === "enable" && schedule.lastSuspension?.resumedAt === null
        ? schedule.lastSuspension
        : null;
    const suspensionFacts = suspension && {
      schedule_id: id,
      expected_revision: expected,
      suspension_reason: suspension.reason,
      suspension_occurrence_id: suspension.occurrenceId,
      ...(suspension.reason === "consecutive_confirmed_failures"
        ? { consecutive_failures: suspension.consecutiveFailures }
        : suspension.reason === "verified_run_incident"
          ? {
              incident_id: suspension.incidentId,
              incident_kind: suspension.incidentKind,
            }
          : {
              suspension_budget_decision_id: suspension.decisionId,
              suspension_budget_window: suspension.budget.window,
            }),
    };
    const budget = command === "enable" ? schedule.suspendOnBudget : null;
    const event = this.events.configuration(id);
    const scheduleFacts = {
      ...(schedule.activeWindow && { active_window: schedule.activeWindow }),
      ...(schedule.missed && { missed_occurrences: schedule.missed }),
      ...(schedule.admissionTimeoutSeconds !== null && {
        admission_timeout_seconds: schedule.admissionTimeoutSeconds,
      }),
      ...this.budgetFacts(budget ?? undefined),
    };
    const decision = await this.authorizeAdministration(
      command,
      this.adminKey(id, expected, command),
      schedule.target,
      [
        id,
        expected,
        command,
        schedule.target,
        ...(schedule.activeWindow ? [schedule.activeWindow] : []),
        ...(schedule.missed ? [schedule.missed] : []),
        ...(schedule.admissionTimeoutSeconds === null
          ? []
          : [schedule.admissionTimeoutSeconds]),
        ...(suspension ? [suspension] : []),
        ...(budget ? [budget] : []),
      ],
      {
        schedule_id: id,
        expected_revision: expected,
        enabled: schedule.enabled,
        timed: event?.timed ?? true,
        interval_seconds:
          schedule.intervalMs === null ? null : schedule.intervalMs / 1000,
        due_at: event?.timed === false ? null : schedule.firstDue,
        concurrency: schedule.concurrency,
        ...(schedule.failureThreshold !== null && {
          failure_threshold: schedule.failureThreshold,
        }),
        ...(schedule.suspendOnIncident !== null && {
          suspend_on_incident: schedule.suspendOnIncident,
        }),
        ...eventFacts(event?.rule),
        ...scheduleFacts,
        ...suspensionFacts,
      },
    );
    return this.saveDecision(command, decision, action);
  }

  private async authorizeAdministration(
    command: string,
    key: string,
    target: AutomationTargetSpec,
    intent: unknown,
    context: NonNullable<GovernedOperation["context"]>,
  ) {
    const template = Object.hasOwn(this.options.targets, target.kind)
      ? this.options.targets[target.kind]?.conversationTemplate?.(target)
      : undefined;
    const facts = {
      ...context,
      ...(template && { conversation_template: template }),
      target_kind: target.kind,
      target_reference: target.reference,
      target_route: target.route ?? null,
      target_digest: canonicalDigest(target),
      workflow_digest: this.workflowDigest(target),
    };
    let scheduleId: string | undefined;
    const policy = this.options.policy;
    const enroll =
      policy?.automationAuthority &&
      ["create", "revise", "enable"].includes(command);
    const decisionId = await policy?.authorize(
      {
        operation: `automation.${command}`,
        operationKey: key,
        scope: this.scope,
        route: target.route ?? "automation",
        target: target.reference,
        intentDigest: canonicalDigest(intent),
        // Sentinel retains parameters for reviewers, while context is transient.
        parameters: facts,
        context: facts,
      },
      enroll
        ? {
            onAutomationSchedule: (id) => {
              scheduleId = id;
            },
          }
        : undefined,
    );
    return { decisionId, scheduleId };
  }

  private scheduleAuthority(id: string, revision?: number) {
    return this.sqlite
      .prepare<
        [string, number | null, number | null],
        { decisionId: string; revision: number; authority: string }
      >(`
      SELECT decision_id AS decisionId, revision, authority FROM automation_schedule_authorities
      WHERE schedule_id = ? AND (? IS NULL OR revision = ?) ORDER BY revision DESC LIMIT 1
    `)
      .get(id, revision ?? null, revision ?? null);
  }

  private saveDecision<T extends AutomationSchedule | null>(
    command: string,
    {
      decisionId: decision,
      scheduleId,
    }: Awaited<ReturnType<AutomationService["authorizeAdministration"]>>,
    action: () => T,
  ): T {
    return this.sqlite
      .transaction(() => {
        const schedule = action();
        if (!schedule) return schedule;
        const prior = this.scheduleAuthority(schedule.id);
        const authority = this.options.policy?.automationAuthority;
        if (
          (scheduleId &&
            (scheduleId !== schedule.id || !authority || !decision)) ||
          (prior &&
            ["revise", "enable"].includes(command) &&
            (!scheduleId || prior.authority !== authority))
        )
          throw new AutomationError(
            "policy_required",
            "The schedule requires a new grant from its original Sentinel project.",
          );
        if (decision)
          this.sqlite
            .prepare(`INSERT INTO automation_schedule_decisions VALUES (?, ?, ?, ?)
        ON CONFLICT(decision_id) DO NOTHING
      `)
            .run(
              decision,
              schedule.id,
              schedule.revision,
              `automation.${command}`,
            );
        if (scheduleId)
          this.sqlite
            .prepare(`INSERT INTO automation_schedule_authorities
          (schedule_id, revision, decision_id, authority) VALUES (?, ?, ?, ?)`)
            .run(schedule.id, schedule.revision, decision, authority);
        return schedule;
      })
      .immediate();
  }

  list(after?: string, limit?: number) {
    return this.scheduler.list(after, limit);
  }

  async listAuthorized(after?: string, limit = 50) {
    const page = this.list(after, limit);
    if (this.options.accessPolicy)
      await authorizeScopedRead(
        this.options.accessPolicy,
        {
          operation: "automation.list",
          scope: this.scope,
          route: this.operationBinding,
          target: "scope",
        },
        { after: after ?? null, limit, page_digest: canonicalDigest(page) },
      );
    return page;
  }

  private async releaseScheduleReplay(
    schedule: AutomationSchedule,
    command: string,
  ) {
    const retained = this.scheduleAuthority(schedule.id);
    const policy = this.options.policy;
    if (retained && retained.authority !== policy?.automationAuthority)
      throw new AutomationError(
        "policy_required",
        "The retained schedule requires its original Sentinel project.",
      );
    // A no-op releases the current definition. It can include a new target
    // that was never part of the caller's original administration decision.
    const access =
      this.options.accessPolicy ??
      (retained && (command !== "create" || schedule.revision !== 1)
        ? policy
        : undefined);
    if (access)
      await authorizeScopedRead(
        access,
        {
          operation: "automation.inspect",
          scope: this.scope,
          route: schedule.target.route ?? this.operationBinding,
          target: schedule.id,
        },
        {
          schedule_id: schedule.id,
          revision: schedule.revision,
          target_kind: schedule.target.kind,
          replay_command: command,
          page_digest: canonicalDigest(schedule),
        },
      );
    return schedule;
  }

  async inspectAuthorized(id: string, after = 0, limit = 50) {
    const page = this.sqlite.transaction(() =>
      this.inspect(id, after, limit),
    )();
    if (this.options.accessPolicy)
      await authorizeScopedRead(
        this.options.accessPolicy,
        {
          operation: "automation.inspect",
          scope: this.scope,
          route: page?.schedule.target.route ?? this.operationBinding,
          target: id,
        },
        {
          schedule_id: id,
          revision: page?.schedule.revision ?? null,
          target_kind: page?.schedule.target.kind ?? null,
          after,
          limit,
          page_digest: canonicalDigest(page),
        },
      );
    return page;
  }

  inspect(id: string, after?: number, limit?: number) {
    const schedule = this.scheduler.inspect(z.uuid().parse(id));
    if (!schedule) return null;
    const config = this.events.configuration(id);
    const policyDecisions = this.sqlite
      .prepare(`SELECT decision_id AS decisionId, revision, operation
      FROM automation_schedule_decisions WHERE schedule_id = ? ORDER BY rowid DESC LIMIT 16
    `)
      .all(id);
    return {
      schedule,
      event: config?.rule ?? null,
      sourceDetail: config?.detail ?? null,
      sourceCheckpoint: config?.checkpoint ?? null,
      occurrences: this.scheduler.history(id, after, limit).map((row) => ({
        ...publicOccurrence(row),
        ...this.events.snapshot(row.id),
      })),
      ...(policyDecisions.length ? { policyDecisions } : {}),
    };
  }

  async tick(limit = 8) {
    const count = z.int().min(1).max(32).parse(limit);
    await this.settleCapacity(count);
    await this.retireIncidentReviews(count);
    for (const { id } of this.scheduler.due()) this.scheduler.take(id);
    await Promise.all(
      this.events
        .due(this.now(), count)
        .map((record) => this.pollEvent(record)),
    );
    const sourceKinds = Object.entries(this.options.sources ?? {})
      .filter(
        ([, source]) => source.dispatchAllowed || source.authorizeDispatch,
      )
      .map(([kind]) => kind);
    const claimed: AutomationOccurrence[] = [];
    const sourceChecks: AutomationOccurrence[] = [];
    for (let index = 0; index < count; index++) {
      const row = this.scheduler.claim(this.leaseMs, undefined, sourceKinds);
      if (!row) break;
      ("sourceCheck" in row ? sourceChecks : claimed).push(row);
    }
    await Promise.all([
      ...claimed.map((row) => this.advance(row)),
      ...sourceChecks.map((row) => this.checkEventAdmission(row)),
    ]);
    await this.settleCapacity(count);
    await this.retireIncidentReviews(count);
    return claimed.length + sourceChecks.length;
  }

  private async settleCapacity(limit: number) {
    const policy = this.options.policy;
    if (!policy?.settleAutomationCapacity || !policy.enforcementIdentity)
      return;
    const pending = this.sqlite
      .prepare<[string, string, number], { id: string; decision: string }>(`
      SELECT occurrence.id, claim.decision_id AS decision FROM automation_capacity_claims claim
      JOIN automation_occurrences occurrence ON occurrence.id = claim.occurrence_id
      WHERE claim.settling = 1 AND claim.policy_identity = ? AND occurrence.scope = ?
      ORDER BY occurrence.sequence LIMIT ?
    `)
      .all(policy.enforcementIdentity, this.scope, limit);
    const remove = this.sqlite.prepare(`DELETE FROM automation_capacity_claims
      WHERE occurrence_id = ? AND decision_id = ? AND settling = 1`);
    await Promise.allSettled(
      pending.map(async ({ id, decision }) => {
        await policy.settleAutomationCapacity?.(decision);
        remove.run(id, decision);
      }),
    );
  }

  private async retireIncidentReviews(
    limit: number,
    scheduleId: string | null = null,
  ) {
    const policy = this.options.policy;
    if (!policy?.closeAdmissionReviews || !policy.enforcementIdentity) return;
    const identity = policy.enforcementIdentity;
    const pending = this.sqlite
      .transaction(() => {
        this.sqlite
          .prepare(`UPDATE automation_incident_authorizations AS review SET retiring = 1
        WHERE retiring = 0 AND EXISTS (
          SELECT 1 FROM automation_occurrences occurrence
          JOIN automation_schedules schedule ON schedule.id = occurrence.schedule_id
          WHERE occurrence.id = review.occurrence_id AND occurrence.scope = ? AND (? IS NULL OR schedule.id = ?)
          AND (schedule.enabled = 0 OR schedule.revision <> occurrence.revision OR
            schedule.suspend_on_incident IS NULL OR occurrence.state IN ('failed', 'skipped') OR
            (occurrence.state = 'admitted' AND occurrence.owner_state = 'settled'))
        )`)
          .run(this.scope, scheduleId, scheduleId);
        return this.sqlite
          .prepare<
            [string, string | null, string | null, string, number, number],
            Pick<
              IncidentAuthorization,
              "id" | "operationKey" | "approvalId"
            > & {
              occurrenceId: string;
              intentDigest: string;
              target: string;
              route: string;
            }
          >(`SELECT review.id, review.operation_key AS operationKey, review.approval_id AS approvalId,
          review.intent_digest AS intentDigest, occurrence.id AS occurrenceId,
          json_extract(occurrence.target, '$.reference') AS target,
          coalesce(json_extract(occurrence.target, '$.route'), 'automation') AS route
        FROM automation_incident_authorizations review
        JOIN automation_occurrences occurrence ON occurrence.id = review.occurrence_id
        WHERE review.retiring = 1 AND occurrence.scope = ? AND (? IS NULL OR occurrence.schedule_id = ?)
          AND (review.policy_identity IS NULL OR review.policy_identity = ?) AND review.retry_at <= ?
        ORDER BY review.retry_at, occurrence.sequence LIMIT ?
      `)
          .all(this.scope, scheduleId, scheduleId, identity, this.now(), limit);
      })
      .immediate();
    const close = policy.closeAdmissionReviews.bind(policy);
    await Promise.all(
      pending.map(async (review) => {
        try {
          const address = {
            operation: "automation.suspend" as const,
            scope: this.scope,
            target: review.target,
            route: review.route,
            intentDigest: review.intentDigest,
          };
          if (review.operationKey)
            await close({ ...address, operationKey: review.operationKey });
          else if (review.approvalId)
            await close({
              ...address,
              approvalId: review.approvalId,
              occurrenceId: review.occurrenceId,
            });
          this.sqlite
            .prepare(
              "DELETE FROM automation_incident_authorizations WHERE id = ? AND retiring = 1",
            )
            .run(review.id);
        } catch {
          this.sqlite
            .prepare(
              "UPDATE automation_incident_authorizations SET retry_at = ? WHERE id = ? AND retiring = 1",
            )
            .run(this.now() + this.pollMs, review.id);
        }
      }),
    );
  }

  private retireMissingIncidentReviews(
    invocation: AutomationInvocation,
    lease: string,
    digests: string[],
  ) {
    this.sqlite
      .prepare(`UPDATE automation_incident_authorizations SET retiring = 1
      WHERE occurrence_id = ? AND retiring = 0 AND intent_digest NOT IN (SELECT value FROM json_each(?))
        AND EXISTS (SELECT 1 FROM automation_occurrences WHERE id = ? AND lease = ? AND lease_until > ?)
    `)
      .run(
        invocation.occurrenceId,
        JSON.stringify(digests),
        invocation.occurrenceId,
        lease,
        this.now(),
      );
  }

  private retainIncidentAuthorization(
    invocation: AutomationInvocation,
    lease: string,
    intentDigest: string,
    identity: string,
  ) {
    const id = randomUUID();
    return this.sqlite
      .transaction(() => {
        this.sqlite
          .prepare(`INSERT OR IGNORE INTO automation_incident_authorizations
        (id, occurrence_id, intent_digest, operation_key, policy_identity)
        SELECT ?, occurrence.id, ?, ?, ? FROM automation_occurrences occurrence
        JOIN automation_schedules schedule ON schedule.id = occurrence.schedule_id
        WHERE occurrence.id = ? AND occurrence.lease = ? AND occurrence.lease_until > ?
          AND schedule.enabled = 1 AND schedule.revision = occurrence.revision
      `)
          .run(
            id,
            intentDigest,
            `automation-incident:${id}`,
            identity,
            invocation.occurrenceId,
            lease,
            this.now(),
          );
        return this.sqlite
          .prepare<[string, string, string, number], IncidentAuthorization>(`
        SELECT review.id, review.operation_key AS operationKey, review.approval_id AS approvalId,
          review.policy_identity AS policyIdentity FROM automation_incident_authorizations review
        JOIN automation_occurrences occurrence ON occurrence.id = review.occurrence_id
          JOIN automation_schedules schedule ON schedule.id = occurrence.schedule_id
        WHERE review.occurrence_id = ? AND review.intent_digest = ? AND review.retiring = 0
          AND occurrence.lease = ? AND occurrence.lease_until > ?
          AND schedule.enabled = 1 AND schedule.revision = occurrence.revision
      `)
          .get(invocation.occurrenceId, intentDigest, lease, this.now());
      })
      .immediate();
  }

  private retainedEventSource(
    scheduleId: string,
    snapshot: ReturnType<AutomationEvents["snapshot"]>,
  ) {
    return (
      snapshot?.eventRule?.source ??
      (snapshot && this.events.configuration(scheduleId)?.rule?.source)
    );
  }

  private async checkEventAdmission(row: AutomationOccurrence) {
    const lease = row.lease;
    if (!lease) return;
    const snapshot = this.events.snapshot(row.id);
    const source = this.retainedEventSource(row.scheduleId, snapshot);
    const eventId = snapshot?.event.id;
    let revoked = false;
    try {
      if (source && eventId) {
        const adapter = this.source(source.kind);
        revoked =
          adapter.dispatchAllowed?.(source, eventId) === false ||
          (await adapter.authorizeDispatch?.(source, eventId)) === false;
      }
    } catch {
      // An unavailable source leaves the original review intact.
    }
    if (
      revoked &&
      this.scheduler.markAdmissionRetirement(
        row.id,
        lease,
        "event_source_revoked",
      )
    ) {
      await this.advance(row);
      return;
    }
    this.scheduler.finishClaim(row.id, lease, {
      state: "pending",
      retryAt: this.nextAttempt(row),
    });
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

  private workflowDigest(target: AutomationTargetSpec) {
    // A host without the original owner must still be able to stop a schedule.
    const owners = this.options.targets;
    return Object.hasOwn(owners, target.kind)
      ? (owners[target.kind]?.workflowDigest?.(target) ?? null)
      : null;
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

  private requireIncidentOwner(
    target: AutomationTargetSpec,
    kind?: RunIncidentKind | null,
  ) {
    const owner = this.owner(target.kind);
    if (
      kind &&
      (!this.options.policy?.enforcementIdentity ||
        (!owner.inspectRunIncident && !owner.inspectRunIncidents) ||
        owner.supportsRunIncidents?.(target) === false)
    )
      throw new AutomationError(
        "incident_suspension_unavailable",
        "Incident suspension requires Sentinel enforcement and an owner that can verify run incidents.",
      );
  }

  private async authorizeIncidentSuspension(
    owner: AutomationTarget,
    invocation: AutomationInvocation,
    receipt: AutomationJson,
    lease: string,
  ) {
    const policy = this.options.policy;
    const schedule = this.scheduler.inspect(invocation.scheduleId);
    const kind = schedule?.suspendOnIncident;
    if (
      !kind ||
      !schedule.enabled ||
      schedule.revision !== invocation.revision ||
      !policy?.enforcementIdentity ||
      (!owner.inspectRunIncident && !owner.inspectRunIncidents)
    )
      return;
    const inspect = async (): Promise<RunIncidentObservations> => {
      try {
        if (owner.inspectRunIncidents) {
          const result = await owner.inspectRunIncidents(
            invocation,
            receipt,
            kind,
          );
          return Array.isArray(result)
            ? { incidents: result, complete: true }
            : result;
        }
        const incident = await owner.inspectRunIncident?.(
          invocation,
          receipt,
          kind,
        );
        return { incidents: incident ? [incident] : [], complete: true };
      } catch {
        return { incidents: [], complete: false };
      }
    };
    const digest = (incident: AutomationRunIncident) =>
      canonicalDigest([invocation, kind, incident]);
    const evidence = await inspect();
    if (evidence.complete)
      this.retireMissingIncidentReviews(
        invocation,
        lease,
        evidence.incidents.map(digest),
      );
    for (const incident of evidence.incidents) {
      const intentDigest = digest(incident);
      const retained = this.retainIncidentAuthorization(
        invocation,
        lease,
        intentDigest,
        policy.enforcementIdentity,
      );
      if (
        !retained ||
        (retained.policyIdentity &&
          retained.policyIdentity !== policy.enforcementIdentity)
      )
        continue;
      const facts = {
        schedule_id: invocation.scheduleId,
        expected_revision: invocation.revision,
        occurrence_id: invocation.occurrenceId,
        target_kind: invocation.target.kind,
        incident_id: incident.id,
        incident_kind: kind,
        run_decision_id: incident.runDecisionId,
        ...(incident.work
          ? {
              work_attempt_id: incident.work.attemptId,
              work_item_id: incident.work.workItemId,
              runner_job_id: incident.work.jobId,
              execution_route: incident.work.route,
            }
          : {}),
        ...(incident.costOverrun
          ? {
              authorized_cost: incident.costOverrun.authorized,
              observed_cost: incident.costOverrun.observed,
              cost_currency: incident.costOverrun.currency ?? null,
            }
          : {}),
      };
      const operation = {
        operation: "automation.suspend",
        operationKey:
          retained.operationKey ??
          `automation-incident:${canonicalDigest([invocation.key, incident.id])}`,
        scope: invocation.scope,
        route: invocation.target.route ?? "automation",
        target: invocation.target.reference,
        intentDigest,
        context: facts,
        parameters: facts,
      };
      try {
        const decisionId = await authorizeReviewedOperation(
          (options) => policy.authorize(operation, options),
          retained.approvalId ?? undefined,
          (approvalId) => {
            this.sqlite
              .prepare(`UPDATE automation_incident_authorizations SET approval_id = ?
              WHERE id = ? AND retiring = 0 AND EXISTS (
                SELECT 1 FROM automation_occurrences WHERE id = ? AND lease = ? AND lease_until > ?
              )
            `)
              .run(
                approvalId,
                retained.id,
                invocation.occurrenceId,
                lease,
                this.now(),
              );
          },
        );
        if (!decisionId) continue;
        const current = await inspect();
        const claim = this.scheduler.scopedOccurrence(invocation.occurrenceId);
        if (
          claim?.lease !== lease ||
          claim.leaseUntil === null ||
          claim.leaseUntil <= this.now()
        )
          return;
        const remaining = current.incidents.map(digest);
        if (current.complete)
          this.retireMissingIncidentReviews(invocation, lease, remaining);
        if (!remaining.includes(intentDigest)) continue;
        return {
          reason: "verified_run_incident" as const,
          incidentId: incident.id,
          incidentKind: kind,
          decisionId,
        };
      } catch {
        // Another accepted execution can have a different incident and policy outcome.
      }
    }
  }

  private async suspendPartialWork(
    row: AutomationOccurrence,
    lease: string,
    owner: AutomationTarget,
    invocation: AutomationInvocation,
    receipt: AutomationJson,
  ) {
    const outcome = await this.authorizeIncidentSuspension(
      owner,
      invocation,
      receipt,
      lease,
    );
    if (!outcome) return false;
    this.scheduler.finishClaim(
      row.id,
      lease,
      {
        state: "uncertain",
        detail: "automation_incident_handoff_cleanup",
        receipt,
        retryAt: this.now() + this.pollMs,
      },
      outcome,
    );
    return true;
  }

  private async advance(row: AutomationOccurrence) {
    if (!row.lease) return;
    const lease = row.lease;
    const snapshot = this.events.snapshot(row.id);
    const invocation = {
      key: `automation:${row.id}`,
      scope: this.scope,
      scheduleId: row.scheduleId,
      occurrenceId: row.id,
      revision: row.revision,
      dueAt: row.dueAt,
      target: row.target,
      event: snapshot?.event,
    };
    let began = row.state !== "pending";
    let nativeDenial:
      | "schedule_changed_before_dispatch"
      | "event_source_revoked"
      | "schedule_window_closed"
      | "admission_expired"
      | undefined;
    const expired = () =>
      row.admissionExpiredAt !== null ||
      (row.admissionDeadline !== null && this.now() >= row.admissionDeadline);
    try {
      const owner = this.owner(row.target.kind);
      if (this.bind(row.target).route !== row.target.route)
        throw new AutomationError(
          "owner_changed",
          "The retained occurrence belongs to another target route.",
        );
      const currentSchedule = this.scheduler.inspect(row.scheduleId);
      const attempt = this.scheduler.admissionAttempt(row.id);
      const inspect = () => {
        if (row.target.kind === "work") {
          const schedule = this.scheduler.inspect(row.scheduleId);
          return owner.inspect(
            invocation,
            row.admissionDeadline ?? undefined,
            schedule?.revision === row.revision
              ? Boolean(
                  schedule.suspendOnBudget ||
                    this.scheduleAuthority(row.scheduleId, row.revision),
                )
              : undefined,
          );
        }
        return row.admissionDeadline === null
          ? owner.inspect(invocation)
          : owner.inspect(invocation, row.admissionDeadline);
      };
      const retire = (
        retirement: AdmissionAttempt,
        rejection?: Extract<AutomationObservation, { state: "rejected" }>,
      ) =>
        this.retireAdmission(
          row,
          owner,
          invocation,
          retirement,
          rejection ? () => Promise.resolve(rejection) : inspect,
          began,
        );
      const retireDenied = async (
        detail: string,
        rejection?: Extract<AutomationObservation, { state: "rejected" }>,
      ) => {
        if (row.state === "admitted" || !isAdmissionRetirementReason(detail))
          return false;
        const retirement = this.scheduler.markAdmissionRetirement(
          row.id,
          lease,
          detail,
        );
        if (!retirement) {
          if (this.scheduler.admissionAttempt(row.id))
            throw new AutomationError(
              "dispatch_claim_lost",
              "The scheduler no longer owns this dispatch.",
            );
          return false;
        }
        await retire(retirement, rejection);
        return true;
      };
      if (row.detail === "automation_incident_handoff_cleanup") {
        const reconcile = owner.settleUnsubmittedIncidentHandoff;
        const observed = await reconcile?.call(owner, invocation);
        if (observed?.state === "active" || observed?.state === "settled") {
          this.scheduler.finishAdmissionRetirement(row.id, lease, {
            state: "admitted",
            ownerState: observed.state,
            receipt: observed.receipt,
            detail: null,
            retryAt: this.now() + this.pollMs,
          });
        } else if (observed?.state === "rejected") {
          this.scheduler.finishAdmissionRetirement(row.id, lease, {
            state: "skipped",
            detail: "verified_run_incident",
          });
        } else {
          this.retainForRetry(row, lease, true, row.detail);
        }
        return;
      }
      if (
        attempt &&
        row.state !== "admitted" &&
        row.detail !== "automation_budget_handoff_cleanup" &&
        (attempt.retirementReason ||
          (!attempt.retired &&
            (!currentSchedule?.enabled ||
              currentSchedule.revision !== row.revision)))
      ) {
        await retire(attempt);
        return;
      }
      if (row.state === "skipped") {
        if (row.detail === "automation_budget_handoff_cleanup") {
          if (!owner.settleUnsubmittedBudgetHandoff)
            throw new AutomationError(
              "owner_unavailable",
              "The route cannot reconcile a blocked budget handoff.",
            );
          const observed =
            await owner.settleUnsubmittedBudgetHandoff(invocation);
          if (observed.state === "uncertain") {
            this.scheduler.finishClaim(row.id, lease, {
              state: "skipped",
              detail: row.detail,
              retryAt: this.now() + this.pollMs,
            });
          } else if (
            observed.state === "active" ||
            observed.state === "settled"
          ) {
            this.scheduler.finishAdmissionRetirement(row.id, lease, {
              state: "admitted",
              ownerState: observed.state,
              receipt: observed.receipt,
              detail: null,
              retryAt: this.now() + this.pollMs,
            });
          } else {
            // A closed handoff must not be reclaimed as a disabled schedule's
            // outstanding admission on the next tick.
            this.scheduler.finishAdmissionRetirement(row.id, lease, {
              state: "skipped",
              detail: "automation_budget_handoff_closed",
            });
          }
          return;
        }
        if (!owner.withdrawPendingBudget)
          throw new AutomationError(
            "owner_unavailable",
            "The route cannot withdraw a pending budget.",
          );
        await owner.withdrawPendingBudget(invocation);
        this.scheduler.finishClaim(row.id, lease, {
          state: "skipped",
          detail: "budget_queue_closed",
        });
        return;
      }
      let observed = await inspect();
      const resumeWorkBudget =
        row.target.kind === "work" &&
        observed.state === "uncertain" &&
        observed.detail === "work_budget_handoff_pending";
      if (
        resumeWorkBudget &&
        observed.state === "uncertain" &&
        observed.receipt &&
        (await this.suspendPartialWork(
          row,
          lease,
          owner,
          invocation,
          observed.receipt,
        ))
      )
        return;
      const expireUnsubmitted =
        owner.expireUnsubmitted ?? owner.revokeUnsubmitted;
      const resumeExpiry =
        expired() &&
        expireUnsubmitted &&
        (observed.state === "uncertain" ||
          (row.admissionExpiredAt !== null &&
            observed.state === "rejected" &&
            ["workflow_cancelled", "event_source_revoked"].includes(
              observed.detail,
            )));
      if (
        resumeWorkBudget ||
        (row.state !== "admitted" &&
          (observed.state === "absent" || resumeExpiry))
      ) {
        const source = this.retainedEventSource(row.scheduleId, snapshot);
        const eventId = invocation.event?.id;
        const adapter =
          !expired() && source ? this.source(source.kind) : undefined;
        const dispatchAllowed = adapter?.dispatchAllowed?.bind(adapter);
        const authorizeSource =
          source && eventId && adapter?.authorizeDispatch
            ? adapter.authorizeDispatch.bind(adapter, source, eventId)
            : undefined;
        const schedule = this.scheduler.inspect(row.scheduleId);
        const current = schedule?.revision === row.revision ? schedule : null;
        const activeWindow = current?.activeWindow;
        const budget = current?.suspendOnBudget;
        const policy = this.options.policy;
        const grant = current?.enabled
          ? this.scheduleAuthority(row.scheduleId)
          : undefined;
        if (
          grant &&
          (grant.revision !== row.revision ||
            grant.authority !== policy?.automationAuthority ||
            !policy?.recheckAutomationBudgetDispatch)
        )
          throw new SentinelPolicyError(
            "policy_unavailable",
            "The schedule requires its original Sentinel project.",
          );
        const retainedCapacity = this.sqlite
          .prepare<[string], { policyIdentity: string }>(`
            SELECT policy_identity AS policyIdentity FROM automation_capacity_claims
            WHERE occurrence_id = ?
          `)
          .get(row.id);
        if (
          retainedCapacity &&
          retainedCapacity.policyIdentity !== policy?.enforcementIdentity
        )
          throw new SentinelPolicyError(
            "policy_unavailable",
            "This occurrence requires its retained Sentinel automation capacity authority.",
          );
        let dispatchDecision: string | undefined;
        let capacityDecision: string | undefined;
        const watchCapacity =
          policy?.enforcementIdentity &&
          policy.reserveAutomationCapacity &&
          policy.settleAutomationCapacity
            ? (decision: string) => {
                capacityDecision = decision;
              }
            : undefined;
        const requireClaim = () => {
          const claim = this.scheduler.scopedOccurrence(row.id);
          if (
            claim?.lease !== lease ||
            claim.leaseUntil === null ||
            claim.leaseUntil <= this.now()
          )
            throw new AutomationError(
              "dispatch_claim_lost",
              "The scheduler no longer owns this dispatch.",
            );
        };
        const recheckBudget = async () => {
          const policy = this.options.policy;
          requireClaim();
          if (!dispatchDecision || !policy?.recheckAutomationBudgetDispatch)
            throw new SentinelPolicyError(
              "policy_unavailable",
              "The host cannot recheck the project budget at handoff.",
            );
          const verified = await policy.recheckAutomationBudgetDispatch(
            dispatchDecision,
            grant ? { id: row.scheduleId, budget: Boolean(budget) } : undefined,
          );
          requireClaim();
          this.recordDecision(row.id, lease, verified);
        };
        const missed = row.eventKey === null ? current?.missed : undefined;
        const currentDenial = () => {
          if (expired()) return "admission_expired";
          const retained = this.scheduler.inspect(row.scheduleId);
          if (!retained?.enabled || retained.revision !== row.revision)
            return "schedule_changed_before_dispatch";
          if (activeWindow && !inActiveWindow(activeWindow, this.now()))
            return "schedule_window_closed";
          if (
            source &&
            eventId &&
            dispatchAllowed &&
            !dispatchAllowed(source, eventId)
          )
            return "event_source_revoked";
        };
        const admit = (sourceDenial?: "event_source_revoked") => {
          if (authorizeSource || capacityDecision) requireClaim();
          nativeDenial ??= currentDenial() ?? sourceDenial;
          if (isAdmissionRetirementReason(nativeDenial))
            this.scheduler.markAdmissionRetirement(row.id, lease, nativeDenial);
          return nativeDenial === undefined;
        };
        const checkSourceBeforeHandoff =
          authorizeSource &&
          (async () => {
            if (!admit()) return false;
            let allowed: boolean;
            try {
              allowed = await authorizeSource();
            } catch {
              if (!admit()) return false;
              throw new AutomationError(
                "event_source_unavailable",
                "The scheduled event source could not be verified at handoff.",
              );
            }
            return admit(allowed ? undefined : "event_source_revoked");
          });
        const handoff = grant && owner.conversationHandoff?.(invocation);
        const authority =
          row.target.kind === "workflow" ||
          row.admissionDeadline !== null ||
          activeWindow ||
          budget ||
          grant ||
          watchCapacity ||
          authorizeSource ||
          (source && eventId && dispatchAllowed)
            ? {
                admissionDeadline: row.admissionDeadline ?? undefined,
                ...(grant && handoff && { startAuthorityId: grant.decisionId }),
                ...((budget || grant) && {
                  checkBudgetBeforeHandoff: recheckBudget,
                }),
                checkSourceBeforeHandoff,
                admit: () => admit(),
              }
            : undefined;
        let denial = currentDenial();
        if (!denial && resumeWorkBudget && !current?.enabled)
          denial = "schedule_changed_before_dispatch";
        if (!denial && authorizeSource && !(await authorizeSource()))
          denial = "event_source_revoked";
        if (!denial) {
          const identity = policy?.closeAdmissionReviews
            ? policy.enforcementIdentity
            : undefined;
          if (
            identity ||
            authorizeSource ||
            (row.target.kind === "workflow" && owner.expireUnsubmitted)
          ) {
            const tracked = this.scheduler.retainAdmissionAttempt(
              row.id,
              lease,
              identity,
            );
            if (
              !tracked ||
              tracked.retired ||
              (tracked.policyIdentity && tracked.policyIdentity !== identity)
            )
              throw new AutomationError(
                "dispatch_claim_lost",
                "The retained dispatch policy is unavailable.",
              );
          }
          const scheduleFacts = {
            ...(grant && { schedule_decision_id: grant.decisionId }),
            ...(activeWindow && { active_window: activeWindow }),
            ...(missed && { missed_occurrences: missed }),
            ...(row.admissionDeadline !== null && {
              admission_deadline: row.admissionDeadline,
            }),
            ...this.budgetFacts(budget ?? undefined, grant?.authority),
          };
          const intent = activeWindow
            ? [invocation, source ?? null, activeWindow]
            : source
              ? [invocation, source]
              : invocation;
          const dispatchIntent =
            row.admissionDeadline !== null
              ? [intent, missed ?? null, row.admissionDeadline]
              : missed
                ? [intent, missed]
                : intent;
          const boundIntent = grant
            ? [dispatchIntent, grant.decisionId]
            : dispatchIntent;
          dispatchDecision = await this.authorizeDispatch(
            row.id,
            lease,
            {
              operation: "automation.dispatch",
              operationKey: invocation.key,
              scope: this.scope,
              route: row.target.route ?? "automation",
              target: row.target.reference,
              intentDigest: canonicalDigest(
                budget ? [boundIntent, budget] : boundIntent,
              ),
              ...(Object.keys(scheduleFacts).length && {
                parameters: scheduleFacts,
              }),
              context: {
                target_kind: row.target.kind,
                target_digest: canonicalDigest(row.target),
                ...(handoff && { conversation_handoff: handoff }),
                workflow_digest: this.workflowDigest(row.target),
                schedule_id: row.scheduleId,
                schedule_revision: row.revision,
                due_at: row.dueAt,
                ...scheduleFacts,
                trigger: invocation.event ? "event" : "timer",
                event_lineage_depth: invocation.event?.lineage.length ?? 0,
                ...(source && {
                  event_source_kind: source.kind,
                  ...(grant && {
                    event_source_digest: canonicalDigest(source),
                  }),
                  event_source_reference: source.reference,
                  event_source_route: source.route ?? null,
                }),
              },
            },
            watchCapacity,
          );
          if (dispatchDecision)
            this.recordDecision(row.id, lease, dispatchDecision);
          denial =
            authorizeSource && !(await authorizeSource())
              ? (currentDenial() ?? "event_source_revoked")
              : currentDenial();
        }
        if (!denial && budget && authorizeSource) {
          await recheckBudget();
          denial = currentDenial();
        }
        if (!denial && retainedCapacity && !capacityDecision)
          throw new SentinelPolicyError(
            "policy_unavailable",
            "Sentinel did not authorize the retained automation capacity claim.",
          );
        if (
          !denial &&
          capacityDecision &&
          policy?.enforcementIdentity &&
          policy.reserveAutomationCapacity
        ) {
          requireClaim();
          this.sqlite
            .prepare(`INSERT INTO automation_capacity_claims
            (occurrence_id, policy_identity, decision_id) VALUES (?, ?, ?)
            ON CONFLICT(occurrence_id) DO NOTHING
          `)
            .run(row.id, policy.enforcementIdentity, capacityDecision);
          const capacity =
            await policy.reserveAutomationCapacity(capacityDecision);
          requireClaim();
          if (capacity === "waiting") {
            this.sqlite
              .prepare(`DELETE FROM automation_capacity_claims
              WHERE occurrence_id = ? AND settling = 0`)
              .run(row.id);
            this.retainForRetry(
              row,
              lease,
              began,
              "automation_capacity_waiting",
            );
            return;
          }
          if (capacity !== "reserved") {
            this.retainForRetry(
              row,
              lease,
              began,
              "automation_capacity_closed",
            );
            return;
          }
          denial = currentDenial();
        }
        if (!denial && grant) {
          await recheckBudget();
          denial = currentDenial();
        }
        if (!denial) {
          if (
            !this.scheduler.begin(
              row.id,
              lease,
              this.now() + this.pollMs,
              resumeWorkBudget,
            )
          )
            return;
          began = true;
          observed = authority
            ? await owner.admit(invocation, authority)
            : await owner.admit(invocation);
          if (
            (nativeDenial === "schedule_window_closed" ||
              nativeDenial === "schedule_changed_before_dispatch") &&
            observed.state === "rejected" &&
            observed.detail === "event_source_revoked"
          )
            observed = { ...observed, detail: nativeDenial };
          if (
            nativeDenial === "admission_expired" &&
            observed.state !== "active" &&
            observed.state !== "settled"
          )
            denial = nativeDenial;
        }
        if (denial) {
          if (await retireDenied(denial)) return;
          if (
            denial === "schedule_changed_before_dispatch" &&
            observed.state === "absent" &&
            (row.state === "dispatching" || row.state === "uncertain")
          ) {
            this.scheduler.finishClaim(row.id, lease, {
              state: "uncertain",
              detail: "schedule_changed_during_dispatch",
              retryAt: this.now() + this.pollMs,
            });
            return;
          }
          if (
            denial === "admission_expired" &&
            !this.scheduler.markAdmissionExpired(row.id, lease)
          )
            return;
          const revoke =
            denial === "admission_expired"
              ? expireUnsubmitted
              : owner.revokeUnsubmitted;
          if (revoke) {
            observed = await revoke.call(owner, invocation);
          } else if (owner.withdrawPendingBudget) {
            await owner.withdrawPendingBudget(invocation);
            observed = await inspect();
          }
          if (
            observed.state === "absent" ||
            (observed.state === "rejected" &&
              ["workflow_cancelled", "event_source_revoked"].includes(
                observed.detail,
              ))
          )
            observed = { state: "rejected", detail: denial };
        }
      }
      if (
        observed.state === "uncertain" &&
        observed.detail === "work_budget_handoff_pending" &&
        observed.receipt &&
        (await this.suspendPartialWork(
          row,
          lease,
          owner,
          invocation,
          observed.receipt,
        ))
      )
        return;
      if (observed.state === "active" || observed.state === "settled") {
        const outcome =
          observed.state === "active"
            ? await this.authorizeIncidentSuspension(
                owner,
                invocation,
                observed.receipt,
                lease,
              )
            : observed.outcome !== "ignored"
              ? (observed.outcome ?? "succeeded")
              : undefined;
        this.scheduler.finishClaim(
          row.id,
          lease,
          {
            state: "admitted",
            ownerState: observed.state,
            receipt: observed.receipt,
            detail: null,
            retryAt: this.now() + this.pollMs,
          },
          outcome,
        );
      } else if (
        observed.state === "rejected" &&
        observed.detail === "admission_expired" &&
        row.state === "admitted" &&
        row.target.kind === "work"
      ) {
        // Older Work wakes reported selection before any execution was accepted.
        // Keep that selection receipt and settle its owner slot after reconciliation.
        this.scheduler.finishClaim(row.id, lease, {
          state: "admitted",
          ownerState: "settled",
          detail: observed.detail,
        });
      } else if (observed.state === "rejected" && row.state !== "admitted") {
        if (await retireDenied(observed.detail, observed)) return;
        if (
          [
            "event_source_revoked",
            "schedule_window_closed",
            "schedule_changed_before_dispatch",
            "admission_expired",
          ].includes(observed.detail)
        ) {
          this.scheduler.finishClaim(row.id, lease, {
            state: "skipped",
            detail: observed.detail,
            receipt: {
              reason: observed.detail,
              ...(observed.detail === "admission_expired" && {
                deadline: observed.admissionDeadline ?? row.admissionDeadline,
              }),
            },
          });
          return;
        }
        this.scheduler.finishClaim(
          row.id,
          lease,
          {
            state: "failed",
            detail: observed.detail,
          },
          observed.outcome === "ignored" ? undefined : "failed",
        );
      } else {
        this.retainForRetry(
          row,
          lease,
          began,
          "detail" in observed ? observed.detail : "owner_receipt_missing",
        );
      }
    } catch (error) {
      if (row.detail === "automation_incident_handoff_cleanup") {
        this.retainForRetry(row, lease, true, row.detail);
        return;
      }
      if (nativeDenial === "admission_expired")
        this.scheduler.markAdmissionExpired(row.id, lease);
      if (
        row.state !== "admitted" &&
        error instanceof SentinelPolicyError &&
        error.code === "policy_denied" &&
        isAdmissionRetirementReason(error.decision?.reason)
      ) {
        if (error.decision?.decision_id)
          this.recordDecision(row.id, lease, error.decision.decision_id);
        this.scheduler.markAdmissionRetirement(
          row.id,
          lease,
          error.decision.reason,
        );
      }
      const retirement = this.scheduler.admissionAttempt(
        row.id,
      )?.retirementReason;
      if (retirement && row.state !== "admitted") {
        const skipped = row.state === "skipped" || !began;
        this.scheduler.finishClaim(row.id, lease, {
          state: skipped ? "skipped" : "uncertain",
          detail: retirement,
          ...(skipped && { receipt: { reason: retirement } }),
          retryAt: this.now() + this.pollMs,
        });
        return;
      }
      if (row.state === "skipped") {
        this.scheduler.finishClaim(row.id, lease, {
          state: "skipped",
          retryAt: this.now() + this.pollMs,
        });
        return;
      }
      if (
        row.target.kind === "workflow" &&
        error instanceof SentinelPolicyError &&
        error.code === "policy_approval_required" &&
        (error.decision?.job_queue ||
          (row.state === "pending" &&
            (error.decision?.reason === "approval_pending" ||
              (row.target.input &&
                typeof row.target.input === "object" &&
                "emergency_capacity" in row.target.input))))
      ) {
        if (error.decision?.decision_id)
          this.recordDecision(row.id, lease, error.decision.decision_id);
        if (
          error.decision?.job_queue ||
          row.detail === "budget_queue_review" ||
          row.detail === "budget_queue_waiting"
        )
          this.scheduler.waitForBudget(
            row,
            lease,
            "budget_queue_review",
            this.nextAttempt(row),
          );
        else
          this.retainForRetry(
            row,
            lease,
            false,
            error.decision?.reason ?? error.code,
          );
        return;
      }
      if (error instanceof SentinelPolicyError && error.decision) {
        if (error.decision.decision_id)
          this.recordDecision(row.id, lease, error.decision.decision_id);
        const reason = error.decision.reason;
        if (error.code === "policy_denied") {
          const budget = error.decision.automation_budget_threshold;
          if (
            reason === "automation_project_budget_reached" &&
            budget?.state === "reached" &&
            error.decision.decision_id
          ) {
            if (
              !this.scheduler.suspendForProjectBudget(
                row.id,
                lease,
                error.decision.decision_id,
                budget,
                began &&
                  Boolean(
                    this.owner(row.target.kind).settleUnsubmittedBudgetHandoff,
                  ),
              )
            )
              this.retainForRetry(row, lease, began, reason);
            return;
          }
          if (reason === "automation_project_budget_unavailable") {
            this.retainForRetry(row, lease, began, reason);
            return;
          }
          if (
            (reason === "budget_admission_deadline_elapsed" ||
              reason === "admission_deadline_elapsed") &&
            row.admissionDeadline !== null
          ) {
            this.scheduler.markAdmissionExpired(row.id, lease);
            this.retainForRetry(row, lease, began, reason);
            return;
          }
          if (reason === "budget_queue_waiting") {
            this.scheduler.waitForBudget(
              row,
              lease,
              reason,
              this.nextAttempt(row),
            );
            return;
          }
          if (
            [
              "budget_queue_full",
              "budget_queue_expired",
              "budget_queue_withdrawn",
            ].includes(reason)
          ) {
            this.scheduler.finishClaim(row.id, lease, {
              state: "failed",
              detail: reason,
            });
            return;
          }
          const interceptedBeforeDispatch =
            reason === "budget_start_rate_exhausted" ||
            reason === "budget_estimate_unverified" ||
            reason === "budget_estimate_stale" ||
            reason === "budget_token_meter_required" ||
            reason === "budget_token_coverage_incomplete" ||
            reason === "budget_usage_period_required" ||
            (reason === "budget_usage_exhausted" &&
              error.decision.usage_budgets?.some(
                ({ metric, period }) =>
                  metric === "cost" || period !== undefined,
              )) ||
            (reason === "budget_concurrency_exhausted" &&
              (error.decision.concurrency_pool_budgets?.some(
                ({ available }) => available === 0,
              ) ||
                error.decision.scoped_concurrency_budgets?.some(
                  ({ available }) => available === 0,
                )));
          const retryableBudget =
            reason === "budget_concurrency_exhausted" ||
            reason === "budget_usage_exhausted" ||
            interceptedBeforeDispatch;
          if (!began && !retryableBudget) {
            this.scheduler.finishClaim(row.id, lease, {
              state: "failed",
              detail: reason,
            });
            return;
          }
          if (retryableBudget) {
            const needsReconciliation =
              interceptedBeforeDispatch && row.state === "pending"
                ? false
                : began;
            this.retainForRetry(row, lease, needsReconciliation, reason);
            return;
          }
        }
      }
      this.retainForRetry(row, lease, began, errorCode(error));
    }
  }

  private recordDecision(occurrence: string, lease: string, decision: string) {
    this.sqlite
      .prepare(`INSERT INTO automation_policy_decisions(occurrence_id, decision_id)
      SELECT ?, ? WHERE EXISTS (SELECT 1 FROM automation_occurrences
        WHERE id = ? AND lease = ? AND lease_until > ?)
      ON CONFLICT(occurrence_id) DO UPDATE SET decision_id = excluded.decision_id
    `)
      .run(occurrence, decision, occurrence, lease, this.now());
  }

  private async retireAdmission(
    row: AutomationOccurrence,
    owner: AutomationTarget,
    invocation: AutomationInvocation,
    attempt: AdmissionAttempt,
    inspect: () => Promise<AutomationObservation>,
    ownerMayHaveAccepted: boolean,
  ) {
    const lease = row.lease;
    if (!lease) return;
    const { policyIdentity, retired, retirementReason } = attempt;
    const seal = owner.revokeUnsubmitted ?? owner.expireUnsubmitted;
    let observed = await inspect();
    if (observed.state !== "active" && observed.state !== "settled" && seal)
      observed = await seal.call(owner, invocation);
    if (observed.state === "active" || observed.state === "settled") {
      this.scheduler.finishAdmissionRetirement(
        row.id,
        lease,
        {
          state: "admitted",
          ownerState: observed.state,
          receipt: observed.receipt,
          detail: null,
          retryAt: this.now() + this.pollMs,
        },
        observed.state === "settled" && observed.outcome !== "ignored"
          ? (observed.outcome ?? "succeeded")
          : undefined,
      );
      return;
    }
    if (observed.state === "uncertain") {
      this.scheduler.finishClaim(row.id, lease, {
        state: "uncertain",
        detail: observed.detail,
        retryAt: this.now() + this.pollMs,
      });
      return;
    }
    const policy = this.options.policy;
    const legacy = policyIdentity
      ? undefined
      : this.sqlite
          .prepare<[string], { approvalId: string }>(
            "SELECT approval_id AS approvalId FROM automation_dispatch_reviews WHERE occurrence_id = ?",
          )
          .get(row.id);
    if (!retired && (policyIdentity || legacy)) {
      if (
        !policy?.closeAdmissionReviews ||
        (policyIdentity && policy.enforcementIdentity !== policyIdentity) ||
        (legacy && !(await policy.inspectApprovalStatus?.(legacy.approvalId)))
      )
        throw new SentinelPolicyError(
          "policy_unavailable",
          "The occurrence requires its retained Sentinel dispatch policy.",
        );
      await policy.closeAdmissionReviews({
        operation: "automation.dispatch",
        operationKey: invocation.key,
        target: row.target.reference,
        route: row.target.route ?? "automation",
        scope: this.scope,
      });
    }
    if (
      !seal &&
      observed.state === "absent" &&
      ownerMayHaveAccepted &&
      row.state !== "skipped"
    ) {
      this.scheduler.finishAdmissionRetirement(row.id, lease, {
        state: "uncertain",
        detail: retirementReason ?? "schedule_changed_during_dispatch",
        retryAt: this.now() + this.pollMs,
      });
      return;
    }
    this.scheduler.finishAdmissionRetirement(row.id, lease, {
      state: "skipped",
      detail:
        retirementReason ??
        (row.detail === "budget_queue_review" ||
        row.detail === "budget_queue_waiting"
          ? "budget_queue_closed"
          : "schedule_changed_before_dispatch"),
      ...(retirementReason && { receipt: { reason: retirementReason } }),
    });
  }

  private async authorizeDispatch(
    occurrence: string,
    lease: string,
    operation: GovernedOperation,
    onAutomationCapacity?: (decisionId: string) => void,
  ) {
    const retained = this.sqlite
      .prepare<[string, string], { approvalId: string }>(`
      SELECT approval_id AS approvalId FROM automation_dispatch_reviews
      WHERE occurrence_id = ? AND intent_digest = ?
    `)
      .get(occurrence, operation.intentDigest);
    const policy = this.options.policy;
    if (!policy && retained)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "The occurrence requires its retained Sentinel dispatch policy.",
      );
    try {
      return await policy?.authorize(
        operation,
        (retained || onAutomationCapacity) && {
          recoverApproval: retained && {
            approvalId: retained.approvalId,
            revalidate: true,
          },
          onAutomationCapacity,
        },
      );
    } catch (error) {
      if (
        error instanceof SentinelPolicyError &&
        error.code === "policy_approval_required" &&
        error.decision?.approval_id &&
        error.decision.approval_id !== retained?.approvalId
      )
        this.sqlite
          .prepare(`INSERT INTO automation_dispatch_reviews(occurrence_id, intent_digest, approval_id)
          SELECT id, ?, ? FROM automation_occurrences WHERE id = ? AND lease = ? AND lease_until > ?
          ON CONFLICT(occurrence_id) DO UPDATE SET
            intent_digest = excluded.intent_digest, approval_id = excluded.approval_id`)
          .run(
            operation.intentDigest,
            error.decision.approval_id,
            occurrence,
            lease,
            this.now(),
          );
      throw error;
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
      retryAt: this.nextAttempt(row),
    });
  }

  private nextAttempt(row: AutomationOccurrence) {
    const now = this.now();
    const next = now + this.pollMs;
    return row.state !== "admitted" &&
      row.admissionDeadline !== null &&
      row.admissionDeadline > now
      ? Math.min(next, row.admissionDeadline)
      : next;
  }
}
