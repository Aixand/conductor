import { type ChildProcessWithoutNullStreams, spawn } from "node:child_process";
import { realpathSync, statSync } from "node:fs";
import { isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";
import {
  localWorkManager,
  workManagerBinding,
} from "@conductor/manager-suite/work-manager";
import { canonicalDigest, operationScope } from "@conductor/operations";
import { z } from "zod";
import type { BindingLease } from "./host-lease.js";
import {
  planTargetsSchema,
  repositoryProfileSchema,
} from "./plan-contracts.js";

export const protocol = "aixand.work/1";
export const maxFrame = 8 * 1024 * 1024;
export const profileSchema = z
  .strictObject({
    ownerProfileId: operationScope,
    mode: z.enum(["managed", "planning"]),
    privateOwnerId: z.uuid().optional(),
    targets: planTargetsSchema.default({}),
    repositories: z
      .record(z.uuid(), repositoryProfileSchema.omit({ repositoryId: true }))
      .default({}),
  })
  .refine((x) => Boolean(x.privateOwnerId) === (x.mode === "managed"));
export type Profile = z.output<typeof profileSchema>;
export const bindingSchema = z.strictObject({
  bindingId: z.uuid(),
  bindingRevision: z.int().positive(),
  rootWorkItemId: z.uuid().nullable(),
  suiteProjectId: z.uuid(),
  repositoryId: z.string().regex(/^[0-9a-f]{64}$/u),
  directory: z.string().refine(isAbsolute),
});
export type Binding = z.output<typeof bindingSchema>;
export type Data = Record<string, unknown>;
export type WorkerScope = {
  principalId?: string;
  actorId?: string;
  workItemId: string;
  assignmentId: string;
  assignmentVersion: number;
  definitionRevision: number;
  expectedVersion: number;
  attemptId: string;
  relatedIds: string[];
};
export function configured(key: string) {
  return z.string().min(1).parse(process.env[key]);
}
export class HostError extends Error {
  constructor(
    readonly code: string,
    readonly status: 403 | 404 | 409 | 422 | 503,
    message: string,
  ) {
    super(message);
  }
}
export function denied(): never {
  throw new HostError(
    "access_denied",
    403,
    "The current Work authority does not permit this action.",
  );
}
export function conflict(
  message = "Refresh this record before retrying.",
): never {
  throw new HostError("version_conflict", 409, message);
}
export function unavailable(): never {
  throw new HostError(
    "unavailable",
    503,
    "The managed Work service is unavailable. Check the original operation before retrying.",
  );
}
export function invalid(): never {
  throw new HostError(
    "invalid_request",
    422,
    "Check the command fields and supported Work operations.",
  );
}
export function missing(): never {
  throw new HostError("not_found", 404, "The Work record is unavailable.");
}
export function verifyDirectory(binding: Binding) {
  try {
    const path = realpathSync.native(binding.directory);
    const identity = statSync(path, { bigint: true });
    if (
      identity.isDirectory() &&
      path === binding.directory &&
      binding.repositoryId ===
        canonicalDigest([path, String(identity.dev), String(identity.ino)])
    )
      return;
  } catch {}
  throw new HostError(
    "stale_binding",
    409,
    "The registered project directory has changed.",
  );
}
function ownerFailure(code: string): never {
  if (code === "UNSUPPORTED_INTERFACE" || code === "PERSISTENCE_NOT_READY")
    throw new HostError(
      "owner_incompatible",
      503,
      "Install the compatible managed Work Manager package and migrate a backup of the workspace before reconnecting.",
    );
  if (/ACCESS_DENIED|INACTIVE|AUTHORI[ZS]|FORBIDDEN|PERMISSION/u.test(code))
    denied();
  if (/NOT_FOUND|SCOPE/u.test(code)) missing();
  if (/CONFLICT|STALE|VERSION|ALREADY|BLOCKED/u.test(code)) conflict();
  if (/PERSISTENCE|UNAVAILABLE|INTERNAL/u.test(code)) unavailable();
  throw new HostError(
    /^[A-Z][A-Z0-9_]{0,126}$/u.test(code)
      ? code.toLowerCase()
      : "invalid_request",
    422,
    "Work Manager rejected this command. Check the current definition and required fields.",
  );
}

// Only translate protocol fields. Map keys, imported documents and arbitrary
// user metadata must survive a round trip without case folding.
const opaque = new Set([
  "metadata",
  "itemIds",
  "item_ids",
  "document",
  "manifest",
  "archive",
  "customFields",
  "custom_fields",
  "valuesById",
  "values_by_id",
]);
export function translate(value: unknown, toOwner: boolean): unknown {
  if (Array.isArray(value))
    return value.map((entry) => translate(entry, toOwner));
  if (!value || typeof value !== "object") return value;
  const mapped: Data = Object.create(null);
  for (const [key, entry] of Object.entries(value)) {
    if (["__proto__", "constructor", "prototype"].includes(key)) invalid();
    const field = /^[a-z][a-zA-Z0-9_]*$/u.test(key)
      ? toOwner
        ? key.replace(/[A-Z]/gu, (c) => `_${c.toLowerCase()}`)
        : key.replace(/_([a-z])/gu, (_, c: string) => c.toUpperCase())
      : key;
    if (Object.hasOwn(mapped, field)) invalid();
    mapped[field] = opaque.has(key) ? entry : translate(entry, toOwner);
  }
  return mapped;
}
const bridge = fileURLToPath(
  new URL(
    "../../../integrations/manager-suite/python/managed_work.py",
    import.meta.url,
  ),
);
const record = z.record(z.string(), z.unknown());
const envelope = z.union([
  z.strictObject({ value: record }),
  z.strictObject({ error: z.string() }),
]);
const description = z.object({
  protocol_version: z.literal(1),
  schema_revision: z.literal("0016"),
  private_owner_id: z.uuid().nullable(),
  operations: z.array(z.string()),
  private_operations: z.array(z.string()),
});
type Pending = {
  resolve: (value: Data) => void;
  reject: (reason: Error) => void;
  timer: NodeJS.Timeout;
};

export class OwnerChannel {
  readonly workspaceId = z
    .uuid()
    .parse(configured("CONDUCTOR_WORK_MANAGER_WORKSPACE"));
  readonly principalId = z
    .uuid()
    .parse(configured("CONDUCTOR_WORK_MANAGER_PRINCIPAL"));
  readonly actorId = z.uuid().parse(configured("CONDUCTOR_WORK_MANAGER_ACTOR"));
  readonly database = configured("CONDUCTOR_WORK_MANAGER_DATABASE");
  readonly python = z
    .string()
    .refine(isAbsolute)
    .parse(configured("CONDUCTOR_WORK_MANAGER_PYTHON"));
  readonly location = workManagerBinding(this);
  readonly route: string;
  readonly operations = new Set<string>();
  readonly incompatible = new Set<string>();
  private child?: ChildProcessWithoutNullStreams;
  private pending?: Pending;
  private tail = Promise.resolve();
  private closed = false;
  constructor(readonly profile: Profile) {
    this.route = canonicalDigest([
      this.location.route,
      profile.ownerProfileId,
      profile.privateOwnerId,
      this.principalId,
    ]);
  }
  async connect() {
    const descriptionResult = description.safeParse(
      await this.send({ kind: "describe" }),
    );
    if (!descriptionResult.success) ownerFailure("UNSUPPORTED_INTERFACE");
    const info = descriptionResult.data;
    if (info.private_owner_id !== (this.profile.privateOwnerId ?? null))
      throw new HostError(
        "owner_changed",
        409,
        "The Work Manager installation does not match this profile.",
      );
    for (const op of info.operations)
      if (
        this.profile.mode === "managed" ||
        !info.private_operations.includes(op)
      )
        this.operations.add(op);
    for (const op of [
      "access",
      "project.get",
      "project.query",
      "project.check",
      "items.query",
      "operation.get",
    ])
      if (!this.operations.has(op)) ownerFailure("UNSUPPORTED_INTERFACE");
    if (this.profile.mode === "managed")
      for (const key of [
        "item.reopen",
        "outcome.exception",
        "blocker.waive",
        "item.override_disposition",
        "assignment.override",
        "assignment.create",
        "assignment.replace",
        "outcome.accept",
        "item.complete",
      ])
        if (!this.operations.has(key)) this.incompatible.add(key);
    await this.call(null, "access", {});
  }
  check() {
    if (this.closed) unavailable();
    const current = statSync(this.location.source);
    if (
      realpathSync(this.database) !== this.location.source ||
      current.dev !== this.location.identity.dev ||
      current.ino !== this.location.identity.ino
    )
      throw new HostError(
        "owner_changed",
        409,
        "The Work Manager database has changed.",
      );
  }
  private stop(child: ChildProcessWithoutNullStreams) {
    if (this.child !== child) return;
    this.child = undefined;
    child.stdin.destroy();
    if (child.exitCode === null && !child.killed) child.kill();
    if (this.pending) {
      clearTimeout(this.pending.timer);
      this.pending.reject(
        new HostError(
          "owner_unavailable",
          503,
          "The owner disconnected. Recover the operation before retrying.",
        ),
      );
      this.pending = undefined;
    }
  }
  close() {
    this.closed = true;
    if (this.child) this.stop(this.child);
  }
  private start() {
    const env: NodeJS.ProcessEnv = { PYTHONUTF8: "1", PYTHONNOUSERSITE: "1" };
    for (const key of [
      "PATH",
      "PYTHONPATH",
      "SystemRoot",
      "SYSTEMROOT",
      "WINDIR",
      "TEMP",
      "TMP",
      "TMPDIR",
      "LANG",
      "VIRTUAL_ENV",
      "HOME",
      "USERPROFILE",
      "LOCALAPPDATA",
      "APPDATA",
    ])
      if (process.env[key]) env[key] = process.env[key];
    const child = spawn(
      this.python,
      ["-B", "-u", bridge, this.location.source],
      { stdio: "pipe", windowsHide: true, env },
    );
    this.child = child;
    const stop = () => this.stop(child);
    child.once("error", stop);
    child.once("exit", stop);
    child.stdin.on("error", stop);
    child.stderr.resume();
    let size = 0;
    const chunks: Buffer[] = [];
    child.stdout.on("data", (chunk: Buffer) => {
      if (this.child !== child) return;
      const request = this.pending;
      size += chunk.length;
      if (!request || size > maxFrame) return stop();
      chunks.push(chunk);
      const end = chunk.indexOf(10);
      if (end < 0) return;
      if (end !== chunk.length - 1) return stop();
      try {
        const result = envelope.parse(
          JSON.parse(Buffer.concat(chunks, size).toString("utf8")),
        );
        chunks.length = 0;
        size = 0;
        clearTimeout(request.timer);
        this.pending = undefined;
        if ("error" in result) {
          try {
            ownerFailure(result.error);
          } catch (error) {
            request.reject(error as Error);
          }
        } else request.resolve(result.value);
      } catch {
        stop();
      }
    });
    return child;
  }
  private send(message: Data, signal?: AbortSignal): Promise<Data> {
    const data = `${JSON.stringify(message)}\n`;
    if (Buffer.byteLength(data) > maxFrame) invalid();
    const run = this.tail.then(() => {
      signal?.throwIfAborted();
      this.check();
      const child = this.child ?? this.start();
      return new Promise<Data>((resolve, reject) => {
        this.pending = {
          resolve,
          reject,
          timer: setTimeout(() => this.stop(child), 30000),
        };
        child.stdin.write(data);
      });
    });
    this.tail = run.then(
      () => {},
      () => {},
    );
    return run;
  }
  scope(binding: Binding | null, worker?: WorkerScope) {
    return translate(
      {
        workspaceId: this.workspaceId,
        actorId: this.actorId,
        principalId: this.principalId,
        privateOwnerId: this.profile.privateOwnerId,
        bindingId: binding?.bindingId ?? this.profile.ownerProfileId,
        bindingRevision: binding?.bindingRevision ?? 1,
        rootWorkItemId: binding?.rootWorkItemId ?? null,
        ...worker,
      },
      true,
    );
  }
  async preflight(
    binding: Binding | null,
    operation: string,
    worker?: WorkerScope,
  ) {
    if (this.incompatible.has(operation)) ownerFailure("UNSUPPORTED_INTERFACE");
    if (!this.operations.has(operation)) denied();
    return z.strictObject({ write: z.boolean(), private: z.boolean() }).parse(
      await this.send({
        kind: "preflight",
        scope: this.scope(binding, worker),
        operation,
      }),
    );
  }
  async call(
    binding: Binding | null,
    operation: string,
    input: Data,
    key?: string,
    worker?: WorkerScope,
    signal?: AbortSignal,
  ) {
    if (this.incompatible.has(operation)) ownerFailure("UNSUPPORTED_INTERFACE");
    if (!this.operations.has(operation)) denied();
    const payload = translate(input, true);
    const value = await this.send(
      {
        kind: "call",
        scope: this.scope(binding, worker),
        operation,
        payload,
        key,
      },
      signal,
    );
    return record.parse(translate(value, false));
  }
  execution(binding: Binding, active: () => boolean, lease?: BindingLease) {
    if (!binding.rootWorkItemId || !this.profile.privateOwnerId) denied();
    return localWorkManager({
      python: this.python,
      database: this.database,
      workspaceId: this.workspaceId,
      actorId: this.actorId,
      managed: {
        route: canonicalDigest([
          this.route,
          binding.bindingId,
          binding.bindingRevision,
          binding.rootWorkItemId,
        ]),
        dispatch: async (operation, payload) => {
          await lease?.checkpoint();
          if (!active()) denied();
          return this.send({
            kind: "legacy",
            scope: this.scope(binding),
            operation,
            payload,
          });
        },
      },
    });
  }
}
