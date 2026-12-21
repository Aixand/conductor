import { createHash, randomBytes, randomUUID } from "node:crypto";
import {
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname, isAbsolute, join } from "node:path";
import { canonicalDigest } from "@conductor/operations";
import { z } from "zod";
import type { Attempt } from "./agent-broker.js";
import { AgentCalls } from "./agent-calls.js";
import { catalog, toolSelection } from "./agent-tools.js";
import {
  type Binding,
  configured,
  conflict,
  type Data,
  denied,
  HostError,
  invalid,
  unavailable,
  type WorkerScope,
} from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";
import type { PlanTarget } from "./plan-contracts.js";

const request = z.strictObject({
  version: z.literal(1),
  session: z.string().regex(/^[a-f0-9]{64}$/u),
  taskId: z.uuid(),
  attemptId: z.uuid(),
  manifest: z.string().length(64),
  name: z.string().max(64),
  input: z.record(z.string(), z.unknown()),
});
type Grant = {
  id: string;
  operation: string;
  digest: string;
  task: string | null;
  native: string | null;
  closed: number;
};
export type AgentSession = {
  binding: Binding;
  input: Attempt;
  worker: NonNullable<PlanTarget["worker"]>;
  scope: WorkerScope;
  id: string;
  manifest: ReturnType<typeof catalog>;
  names: ReturnType<typeof toolSelection>["names"];
};
type Live = AgentSession & {
  path: string;
  busy: boolean;
  lastCleanup: number;
  lastRecovery: number;
};
function home() {
  const path = configured("CONDUCTOR_MANAGER_DESCRIPTOR");
  if (!isAbsolute(path) || realpathSync(path) !== path) denied();
  const root = join(dirname(path), "work-grants");
  privateDirectory(root);
  return root;
}
function privateDirectory(path: string) {
  mkdirSync(path, { mode: 0o700, recursive: true });
  const stat = lstatSync(path);
  if (
    realpathSync(path) !== path ||
    !stat.isDirectory() ||
    (process.platform !== "win32" &&
      ((stat.mode & 0o077) !== 0 || stat.uid !== process.getuid?.()))
  )
    denied();
}
function publish(path: string, value: unknown) {
  const tmp = `${path}.${randomUUID()}`;
  try {
    const data = JSON.stringify(value);
    writeFileSync(
      tmp,
      Buffer.byteLength(data) > 950000 ? '{"error":"oversized"}' : data,
      { encoding: "utf8", mode: 0o600, flag: "wx", flush: true },
    );
    renameSync(tmp, path);
  } finally {
    rmSync(tmp, { force: true });
  }
}
function enrollment(operation: string) {
  return join(
    home(),
    `${createHash("sha256").update(operation).digest("hex")}.json`,
  );
}
function code(error: unknown) {
  if (error instanceof HostError) return error.code;
  if (error instanceof z.ZodError) return "invalid_request";
  if (
    error instanceof Error &&
    "code" in error &&
    String(error.code).includes("approval")
  )
    return "approval_pending";
  return "unavailable";
}
/** Only the private Suite owner and this process can open the attempt mailbox.
 * It contains no operator credential. The worker never receives its path as a tool argument. */
export class AgentSessions {
  private readonly live = new Map<string, Live>();
  private readonly calls: AgentCalls;
  private timer?: NodeJS.Timeout;
  constructor(private readonly runtime: Runtime) {
    this.calls = new AgentCalls(runtime);
    runtime.journal.db.exec(`CREATE TABLE IF NOT EXISTS agent_grants(
 authority TEXT NOT NULL,attempt TEXT NOT NULL,id TEXT UNIQUE NOT NULL,operation TEXT UNIQUE NOT NULL,
 digest TEXT NOT NULL,task TEXT,native TEXT,closed INTEGER DEFAULT 0,PRIMARY KEY(authority,attempt));`);
  }
  close() {
    clearInterval(this.timer);
    this.live.clear();
  }
  async attempt(binding: Binding, input: Attempt) {
    const { auth, journal, owner } = this.runtime;
    const authority = auth.authority(binding),
      attempt = input.attemptId;
    const grant = () =>
      journal.db
        .prepare("SELECT * FROM agent_grants WHERE authority=? AND attempt=?")
        .get(authority, attempt) as Grant | undefined;
    const prior = grant();
    if (input.terminal) {
      this.live.delete(attempt);
      journal.db
        .prepare(
          "UPDATE agent_grants SET closed=1 WHERE authority=? AND attempt=?",
        )
        .run(authority, attempt);
      journal.db
        .prepare(
          "UPDATE agent_messages SET state='review_required' WHERE authority=? AND attempt=? AND state='pending' AND kind='discovery'",
        )
        .run(authority, attempt);
      if (prior) {
        rmSync(enrollment(prior.operation), { force: true });
        const path = join(home(), prior.id);
        if (existsSync(path) && realpathSync(path) === path) {
          for (const file of readdirSync(path))
            if (/^[a-f0-9-]{36}\.(request|reply)$/.test(file))
              rmSync(join(path, file), { force: true });
          try {
            rmdirSync(path);
          } catch (error) {
            if (
              !(
                error instanceof Error &&
                "code" in error &&
                ["ENOENT", "ENOTEMPTY", "EBUSY"].includes(String(error.code))
              )
            )
              throw error;
          }
        }
      }
      return;
    }
    const profile = owner.profile.targets[input.targetId];
    if (!profile || canonicalDigest(profile) !== input.targetDigest) denied();
    const { worker } = profile;
    const { names } = toolSelection(profile);
    if (!worker || !names.length) return;
    const manifest = catalog(names);
    if (
      !input.assignmentId ||
      !input.assignmentVersion ||
      !input.actorId ||
      input.toolManifest !== manifest.manifest
    )
      denied();
    const scope: WorkerScope = {
      principalId: worker.principalId,
      actorId: input.actorId,
      workItemId: input.workItemId,
      expectedVersion: input.expectedVersion,
      definitionRevision: input.definitionRevision,
      attemptId: attempt,
      assignmentId: input.assignmentId,
      assignmentVersion: input.assignmentVersion,
      relatedIds: worker.relatedIds ?? [],
    };
    const digest = canonicalDigest([
      authority,
      scope,
      input.runId,
      input.targetId,
      input.targetDigest,
      input.mode,
      input.expiresAt,
      manifest.manifest,
    ]);
    const session = {
      binding,
      input,
      scope,
      worker,
      names,
      manifest,
      id: prior?.id ?? randomBytes(32).toString("hex"),
    };
    if (prior && (prior.digest !== digest || prior.closed)) denied();
    if (!prior || input.ownerOperationId) await this.calls.admit(session);
    if (!prior && !input.ownerOperationId) return;
    if (!prior) {
      journal.db
        .prepare(
          "INSERT OR IGNORE INTO agent_grants(authority,attempt,id,operation,digest) VALUES(?,?,?,?,?)",
        )
        .run(authority, attempt, session.id, input.ownerOperationId, digest);
    }
    const row = grant();
    if (
      !row ||
      row.closed ||
      row.digest !== digest ||
      (input.ownerOperationId && input.ownerOperationId !== row.operation)
    )
      conflict();
    const native = input.reference;
    if (
      native &&
      (native.schema !== "conductor.work-delegation-ref/v1" ||
        (row.task && row.task !== native.assignmentId) ||
        (row.native && row.native !== native.attemptId))
    )
      denied();
    if (native)
      journal.db
        .prepare(
          "UPDATE agent_grants SET task=?,native=? WHERE id=? AND task IS NULL",
        )
        .run(native.assignmentId, native.attemptId, row.id);
    const previous = this.live.get(attempt);
    if (previous) {
      previous.input = input;
      return;
    }
    const path = join(home(), row.id);
    privateDirectory(path);
    this.live.set(attempt, {
      ...session,
      id: row.id,
      path,
      busy: false,
      lastCleanup: 0,
      lastRecovery: 0,
    });
    publish(enrollment(row.operation), {
      version: 1,
      session: row.id,
      manifest: manifest.manifest,
      expiresAt: input.expiresAt,
    });
    this.timer ??= setInterval(() => {
      for (const entry of this.live.values())
        if (!entry.busy) void this.drain(entry).catch(() => undefined);
    }, 200).unref();
  }
  private async drain(session: Live) {
    session.busy = true;
    try {
      if (realpathSync(session.path) !== session.path) denied();
      const now = Date.now();
      if (now - session.lastRecovery > 15000) {
        session.lastRecovery = now;
        await this.calls.recover(session);
      }
      const files = readdirSync(session.path);
      if (now - session.lastCleanup > 60000) {
        session.lastCleanup = now;
        for (const file of files)
          if (
            /^[a-f0-9-]{36}\.reply$/u.test(file) &&
            now - lstatSync(join(session.path, file)).mtimeMs > 120000
          )
            rmSync(join(session.path, file), { force: true });
      }
      for (const name of files
        .filter((f) => /^[a-f0-9-]{36}\.request$/u.test(f))
        .slice(0, 8)) {
        if (this.live.get(session.input.attemptId) !== session) return;
        const path = join(session.path, name),
          reply = path.replace(/\.request$/u, ".reply");
        let result: Data;
        try {
          const stat = lstatSync(path);
          if (
            !stat.isFile() ||
            stat.nlink !== 1 ||
            stat.size > 128000 ||
            realpathSync(path) !== path
          )
            invalid();
          const payload = request.parse(JSON.parse(readFileSync(path, "utf8")));
          if (
            payload.session !== session.id ||
            payload.manifest !== session.manifest.manifest
          )
            denied();
          if (
            !this.runtime.journal.db
              .prepare(
                "UPDATE agent_grants SET task=?,native=? WHERE id=? AND closed=0 AND (task IS NULL OR (task=? AND native=?))",
              )
              .run(
                payload.taskId,
                payload.attemptId,
                session.id,
                payload.taskId,
                payload.attemptId,
              ).changes
          )
            denied();
          result = {
            value: await this.calls.execute(
              session,
              payload.name,
              payload.input,
            ),
          };
        } catch (error) {
          result = { error: code(error) };
        }
        if (this.live.get(session.input.attemptId) !== session) return;
        publish(reply, result);
        rmSync(path, { force: true });
      }
    } catch {
      unavailable();
    } finally {
      session.busy = false;
    }
  }
}
