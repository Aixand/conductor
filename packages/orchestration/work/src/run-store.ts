import { randomUUID } from "node:crypto";
import { canonicalDigest, openPrivateDatabase } from "@conductor/operations";
import { WorkError } from "./contracts.js";
import type {
  CoordinatorOptions,
  MemberExecution,
  WorkRun,
  WorkRunPlan,
} from "./plan-contracts.js";
import {
  mandateAllowsDispatch,
  refreshSupervision,
} from "./supervision-commands.js";

type RecordRow = { body: string };
type SavedOperation = { digest: string; body: string | null };
type Leader = { worker: string; generation: number; expires: number };
export type Occurrence = {
  reason?: string;
  reviewId?: string;
  runPlanId: string;
  planRevision: number;
  occurrence: number;
  due: number;
  items: number;
  failures: number;
  retries: number;
  lastRunId: string;
  state: string;
  cursor?: string;
};
export const finished = new Set([
  "completed",
  "partial",
  "failed",
  "cancelled",
  "expired",
]);
export function conflict(
  message = "The reviewed state changed. Refresh the snapshot before continuing.",
): never {
  throw new WorkError("conflict", message);
}
function decode<T>(row: RecordRow | undefined): T {
  if (!row)
    throw new WorkError(
      "not_found",
      "The requested Work record is unavailable.",
    );
  return JSON.parse(row.body) as T;
}

/** Each transaction is local and synchronous. Owner operations run between transactions. */
export class RunStore {
  private readonly db;
  readonly identity: string;
  readonly scope: string;
  readonly worker = `${process.pid}:${randomUUID()}`;
  private generation = 0;
  constructor(options: CoordinatorOptions) {
    const { directory, binding, principal, owner } = options;
    this.identity = canonicalDigest([
      binding.bindingId,
      binding.bindingRevision,
      principal,
      owner.route,
    ]);
    this.scope = canonicalDigest([binding.workspaceId, binding.conductorScope]);
    this.db = openPrivateDatabase(directory, "work-runs.sqlite3");
    this.db.pragma("busy_timeout = 5000");
    this.db.pragma("journal_mode = WAL");
    this.db.pragma("synchronous = FULL");
    this.atomic(() =>
      this.db.exec(`
      CREATE TABLE IF NOT EXISTS plans(identity TEXT, id TEXT, revision INTEGER, digest TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(identity,id,revision));
      CREATE TABLE IF NOT EXISTS runs(identity TEXT, id TEXT, revision INTEGER, status TEXT, body TEXT NOT NULL, PRIMARY KEY(identity,id));
      CREATE TABLE IF NOT EXISTS commands(identity TEXT, key TEXT, digest TEXT NOT NULL, body TEXT, PRIMARY KEY(identity,key));
      CREATE TABLE IF NOT EXISTS preview_identity(identity TEXT,key TEXT,id TEXT,expires TEXT,PRIMARY KEY(identity,key));
      CREATE TABLE IF NOT EXISTS effect_generations(identity TEXT, key TEXT, generation INTEGER, PRIMARY KEY(identity,key));
      CREATE TABLE IF NOT EXISTS command_targets(identity TEXT, key TEXT, action TEXT NOT NULL, runId TEXT, attemptId TEXT, PRIMARY KEY(identity,key));
      CREATE TABLE IF NOT EXISTS events(sequence INTEGER PRIMARY KEY AUTOINCREMENT, identity TEXT, run TEXT, revision INTEGER, body TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS by_run ON events(identity,run,sequence);
      CREATE TABLE IF NOT EXISTS leaders(identity TEXT PRIMARY KEY,worker TEXT,generation INTEGER,expires INTEGER);
      CREATE TABLE IF NOT EXISTS claims(scope TEXT,item TEXT,run TEXT,request TEXT,provider TEXT,PRIMARY KEY(scope,item),UNIQUE(request));
      CREATE TABLE IF NOT EXISTS schedules(identity TEXT, plan TEXT, body TEXT NOT NULL, PRIMARY KEY(identity,plan));
      CREATE TABLE IF NOT EXISTS wakes(identity TEXT, plan TEXT, occurrence INTEGER, key TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(identity,plan,occurrence));
      CREATE TABLE IF NOT EXISTS dispatch_cursor(identity TEXT PRIMARY KEY, checkpoint TEXT);
      PRAGMA user_version=1;
    `),
    );
  }
  atomic<T>(fn: () => T): T {
    return this.db.transaction(fn).immediate();
  }
  close() {
    this.db
      .prepare("UPDATE leaders SET expires=0 WHERE identity=? AND worker=?")
      .run(this.identity, this.worker);
    this.db.close();
  }
  acquire() {
    const now = Date.now();
    // This private journal is local to one host. A killed owner cannot renew
    // its lease. Keep the TTL for legacy or unverifiable owners and PID reuse.
    const live = this.db
      .prepare<[string, string, number], Leader>(
        "SELECT * FROM leaders WHERE identity=? AND worker<>? AND expires>?",
      )
      .get(this.identity, this.worker, now);
    if (live) {
      const pid = Number(/^([1-9]\d*):[a-f0-9-]{36}$/.exec(live.worker)?.[1]);
      if (!Number.isSafeInteger(pid) || pid === process.pid) return false;
      try {
        process.kill(pid, 0);
        return false;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ESRCH") return false;
      }
      this.db
        .prepare(
          "UPDATE leaders SET expires=0 WHERE identity=? AND worker=? AND generation=? AND expires=?",
        )
        .run(this.identity, live.worker, live.generation, live.expires);
    }
    const row = this.db
      .prepare<[string, string, number, number, number], Leader>(`
      INSERT INTO leaders VALUES (?,?,1,?) ON CONFLICT(identity) DO UPDATE SET
      worker=excluded.worker, generation=generation+(worker<>excluded.worker OR expires<=?),expires=excluded.expires
      WHERE worker=excluded.worker OR expires<=? RETURNING *
    `)
      .get(this.identity, this.worker, now + 60_000, now, now);
    if (!row) return false;
    this.generation = row.generation;
    return true;
  }
  fenced() {
    return !!this.db
      .prepare(
        "SELECT 1 FROM leaders WHERE identity=? AND worker=? AND generation=? AND expires>?",
      )
      .get(this.identity, this.worker, this.generation, Date.now());
  }
  previewIdentity(key: string, minutes: number) {
    this.db
      .prepare("INSERT OR IGNORE INTO preview_identity VALUES(?,?,?,?)")
      .run(
        this.identity,
        key,
        randomUUID(),
        new Date(Date.now() + minutes * 60_000).toISOString(),
      );
    return (
      this.db
        .prepare<[string, string], { id: string; expires: string }>(
          "SELECT id,expires FROM preview_identity WHERE identity=? AND key=?",
        )
        .get(this.identity, key) ?? conflict()
    );
  }
  begin(key: string, action: string, input: unknown) {
    const digest = canonicalDigest([action, input]);
    return this.atomic(() => {
      this.db
        .prepare("INSERT OR IGNORE INTO commands VALUES(?,?,?,NULL)")
        .run(this.identity, key, digest);
      const previous = this.db
        .prepare<[string, string], SavedOperation>(
          "SELECT digest,body FROM commands WHERE identity=? AND key=?",
        )
        .get(this.identity, key);
      if (previous?.digest !== digest)
        conflict("Operation key already used with different arguments.");
      const target = input as { runId?: string; attemptId?: string };
      this.db
        .prepare("INSERT OR IGNORE INTO command_targets VALUES(?,?,?,?,?)")
        .run(
          this.identity,
          key,
          action,
          target.runId ?? null,
          target.attemptId ?? null,
        );
      if (previous.body === null && target.attemptId && target.runId) {
        const generation = this.run(target.runId).stopGeneration;
        this.db
          .prepare("INSERT OR IGNORE INTO effect_generations VALUES(?,?,?)")
          .run(this.identity, key, generation);
        if (
          !this.db
            .prepare(
              "SELECT 1 FROM effect_generations WHERE identity=? AND key=? AND generation=?",
            )
            .get(this.identity, key, generation)
        )
          conflict(
            "The run stopped after this operation was requested. Review the attempt again.",
          );
      }
      return previous.body === null
        ? null
        : (JSON.parse(previous.body) as unknown);
    });
  }
  receipt(key: string) {
    const row = this.db
      .prepare<
        [string, string],
        {
          action: string;
          runId: string | null;
          attemptId: string | null;
          body: string;
        }
      >(
        "SELECT action,runId,attemptId,body FROM commands JOIN command_targets USING(identity,key) WHERE identity=? AND key=? AND body IS NOT NULL",
      )
      .get(this.identity, key);
    return row && { ...row, body: JSON.parse(row.body) as unknown };
  }
  commit<T>(key: string, write: () => T): T {
    return this.atomic(() => {
      const previous = this.db
        .prepare<[string, string], SavedOperation>(
          "SELECT digest,body FROM commands WHERE identity=? AND key=?",
        )
        .get(this.identity, key);
      if (!previous) conflict();
      if (previous.body !== null) return JSON.parse(previous.body) as T;
      const body = write();
      this.db
        .prepare("UPDATE commands SET body=? WHERE identity=? AND key=?")
        .run(JSON.stringify(body), this.identity, key);
      return body;
    });
  }
  plan(id: string, revision?: number) {
    return decode<WorkRunPlan>(
      this.db
        .prepare<[string, string, number | null], RecordRow>(
          "SELECT body FROM plans WHERE identity=? AND id=? AND revision=coalesce(?,revision) ORDER BY revision DESC LIMIT 1",
        )
        .get(this.identity, id, revision ?? null),
    );
  }
  plans() {
    return this.db
      .prepare<[string], RecordRow>(
        "SELECT body FROM plans WHERE identity=? ORDER BY rowid DESC",
      )
      .all(this.identity)
      .map((row) => decode<WorkRunPlan>(row));
  }
  addPlan(plan: WorkRunPlan) {
    const last = this.db
      .prepare<[string, string], { revision: number }>(
        "SELECT max(revision) AS revision FROM plans WHERE identity=? AND id=?",
      )
      .get(this.identity, plan.runPlanId);
    if ((last?.revision ?? 0) + 1 !== plan.planRevision) conflict();
    this.db
      .prepare("INSERT INTO plans VALUES(?,?,?,?,?)")
      .run(
        this.identity,
        plan.runPlanId,
        plan.planRevision,
        plan.planDigest,
        JSON.stringify(plan),
      );
    return plan;
  }
  approve(plan: WorkRunPlan) {
    const current = this.plan(plan.runPlanId);
    if (current.planDigest !== plan.planDigest || current.state === "ready")
      conflict();
    this.db
      .prepare(
        "UPDATE plans SET body=? WHERE identity=? AND id=? AND revision=? AND digest=?",
      )
      .run(
        JSON.stringify(plan),
        this.identity,
        plan.runPlanId,
        plan.planRevision,
        plan.planDigest,
      );
    return plan;
  }
  run(id: string) {
    return decode<WorkRun>(
      this.db
        .prepare<[string, string], RecordRow>(
          "SELECT body FROM runs WHERE identity=? AND id=?",
        )
        .get(this.identity, id),
    );
  }
  hasActiveRun() {
    return !!this.db
      .prepare(
        "SELECT 1 FROM runs WHERE identity=? AND status IN ('running','waiting','stopping','paused') LIMIT 1",
      )
      .get(this.identity);
  }
  runs(active = false) {
    return this.db
      .prepare<[string, number], RecordRow>(
        "SELECT body FROM runs WHERE identity=? AND (?=0 OR status IN ('running','waiting','stopping','paused')) ORDER BY rowid DESC",
      )
      .all(this.identity, +active)
      .map((row) => decode<WorkRun>(row));
  }
  save(run: WorkRun, action: string, worker = false) {
    this.atomic(() => {
      if (worker && !this.fenced()) conflict("Coordinator lease expired.");
      refreshSupervision(run);
      const version = run.version + 1;
      const body = JSON.stringify({ ...run, version });
      const result =
        run.version === 0
          ? this.db
              .prepare("INSERT OR IGNORE INTO runs VALUES(?,?,?,?,?)")
              .run(this.identity, run.runId, version, run.state, body)
          : this.db
              .prepare(
                "UPDATE runs SET revision=?,status=?,body=? WHERE identity=? AND id=? AND revision=?",
              )
              .run(
                version,
                run.state,
                body,
                this.identity,
                run.runId,
                run.version,
              );
      if (!result.changes) conflict();
      this.db
        .prepare(
          "INSERT INTO events(identity,run,revision,body) VALUES(?,?,?,?)",
        )
        .run(
          this.identity,
          run.runId,
          version,
          JSON.stringify({
            action,
            state: run.state,
            version,
            at: new Date().toISOString(),
          }),
        );
      run.version = version;
    });
    return run;
  }
  eventPage(after: number) {
    const items = this.db
      .prepare<
        [string, number],
        { sequence: number; runId: string; revision: number }
      >(
        "SELECT sequence,run runId,revision FROM events WHERE identity=? AND sequence>? ORDER BY sequence LIMIT 100",
      )
      .all(this.identity, after);
    return { items };
  }
  changes(runId: string, after: number) {
    const rows = this.db
      .prepare<[string, string, number], RecordRow & { sequence: number }>(
        "SELECT sequence,body FROM events WHERE identity=? AND run=? AND sequence>? ORDER BY sequence LIMIT 100",
      )
      .all(this.identity, runId, after);
    const reset =
      after !== 0 &&
      !this.db
        .prepare(
          "SELECT 1 FROM events WHERE identity=? AND run=? AND sequence=?",
        )
        .get(this.identity, runId, after);
    return {
      reset,
      items: reset
        ? []
        : rows.map((row) => ({
            sequence: row.sequence,
            ...JSON.parse(row.body),
          })),
      cursor: reset ? 0 : (rows.at(-1)?.sequence ?? after),
    };
  }
  canDispatch(run: WorkRun, member: MemberExecution) {
    if (!this.fenced() || Date.parse(run.expiresAt) <= Date.now()) return false;
    const current = this.run(run.runId);
    return (
      mandateAllowsDispatch(current) &&
      !current.stopReason &&
      ["running", "waiting"].includes(current.state) &&
      current.members.some(
        (item) =>
          item.released &&
          !item.ownerSettled &&
          item.requestKey === member.requestKey &&
          item.generation === member.generation &&
          item.state === "admitting",
      ) &&
      current.stopGeneration === run.stopGeneration &&
      !!this.db
        .prepare(
          "SELECT 1 FROM claims WHERE scope=? AND item=? AND run=? AND request=?",
        )
        .get(this.scope, member.workItemId, run.runId, member.requestKey)
    );
  }
  claim(run: WorkRun, member: MemberExecution, maxConcurrency: number) {
    return this.atomic(() => {
      if (
        !this.fenced() ||
        !mandateAllowsDispatch(run) ||
        !member.released ||
        member.ownerSettled ||
        !["queued", "waiting"].includes(member.state) ||
        run.version !== this.run(run.runId).version ||
        run.stopReason ||
        run.state === "paused"
      )
        conflict();
      const provider = member.provider ?? member.targetId;
      const count = this.db
        .prepare<
          [string, string, string],
          { active: number; provider: number }
        >(
          "SELECT sum(run=?) active,sum(provider=?) provider FROM claims WHERE scope=?",
        )
        .get(run.runId, provider, this.scope);
      if (
        (count?.active ?? 0) >= run.limits.concurrency ||
        (count?.provider ?? 0) >= maxConcurrency
      )
        return false;
      if (
        !this.db
          .prepare("INSERT OR IGNORE INTO claims VALUES(?,?,?,?,?)")
          .run(
            this.scope,
            member.workItemId,
            run.runId,
            member.requestKey,
            provider,
          ).changes
      )
        return false;
      member.state = "admitting";
      delete member.waitReason;
      run.state = "running";
      this.save(run, "claim", true);
      return true;
    });
  }
  release(run: WorkRun, member: MemberExecution) {
    this.atomic(() => {
      this.save(run, "settled", true);
      this.db
        .prepare(
          "DELETE FROM claims WHERE scope=? AND item=? AND run=? AND request=?",
        )
        .run(this.scope, member.workItemId, run.runId, member.requestKey);
    });
  }
  cursor(checkpoint?: string) {
    if (checkpoint)
      this.db
        .prepare("INSERT OR REPLACE INTO dispatch_cursor VALUES(?,?)")
        .run(this.identity, checkpoint);
    return (
      this.db
        .prepare<[string], { checkpoint: string }>(
          "SELECT checkpoint FROM dispatch_cursor WHERE identity=?",
        )
        .get(this.identity)?.checkpoint ?? null
    );
  }
  schedules() {
    return this.db
      .prepare<[string], RecordRow>(
        "SELECT body FROM schedules WHERE identity=?",
      )
      .all(this.identity)
      .map((row) => decode<Occurrence>(row));
  }
  schedule(source: Occurrence) {
    this.db
      .prepare("INSERT OR REPLACE INTO schedules VALUES(?,?,?)")
      .run(this.identity, source.runPlanId, JSON.stringify(source));
  }
  updateActiveSchedule(source: Occurrence) {
    return (
      this.db
        .prepare(`UPDATE schedules SET body=? WHERE identity=? AND plan=?
      AND json_extract(body,'$.lastRunId')=? AND json_extract(body,'$.state')='active'`)
        .run(
          JSON.stringify(source),
          this.identity,
          source.runPlanId,
          source.lastRunId,
        ).changes === 1
    );
  }
  wake(source: Occurrence, key: string) {
    this.db
      .prepare("INSERT OR IGNORE INTO wakes VALUES(?,?,?,?,?)")
      .run(
        this.identity,
        source.runPlanId,
        source.occurrence,
        key,
        JSON.stringify(source),
      );
  }
}
