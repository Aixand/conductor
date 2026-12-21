import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  constants,
  existsSync,
  lstatSync,
  mkdirSync,
  realpathSync,
  statSync,
} from "node:fs";
import { open, readFile, rm } from "node:fs/promises";
import { isAbsolute, join, relative, sep } from "node:path";
import { promisify } from "node:util";
import {
  canonicalDigest,
  openPrivateDatabase,
  operationKey,
} from "@conductor/operations";
import { z } from "zod";
import { WorkError } from "./contracts.js";
import {
  attemptGetSchema,
  type CheckoutView,
  type CoordinatorOptions,
  type MemberExecution,
  pageFields,
  type RepositoryProfile,
  type RunBudget,
} from "./plan-contracts.js";
import type { RepositoryPin } from "./plans.js";
import { releaseCheckoutWorker } from "./release.js";
import { conflict } from "./run-store.js";

// Git for Windows may expand a short temporary path or change its casing.
// Resolve both sides through the filesystem before checking checkout identity.
const physicalPath =
  process.platform === "win32" ? realpathSync.native : realpathSync;
const execute = promisify(execFile);
const hash = z.string().regex(/^[a-f0-9]{40,64}$/u);
const page = attemptGetSchema.extend(pageFields);
const write = attemptGetSchema.extend({
  operationKey,
  bindingRevision: z.int().positive(),
  leaseId: z.uuid(),
  generation: z.int().positive(),
  expectedHead: hash,
});
export const checkoutActions = {
  "attempts.changes": page,
  "attempts.files": page.extend({ fileId: hash.optional() }),
  "attempts.test-profiles": page,
  "attempts.test-receipts": page,
  "attempts.integration-preview": attemptGetSchema,
  "attempts.save": write.extend({
    fileId: hash,
    expectedDigest: hash,
    content: z.string().max(1024 * 1024),
  }),
  "attempts.test": write.extend({ profileId: z.string().min(1).max(128) }),
  "attempts.commit": write.extend({
    changeDigest: hash,
    message: z.string().trim().min(1).max(1000),
  }),
  "attempts.integrate": write.extend({ changeDigest: hash, targetHead: hash }),
  "attempts.cleanup": write.extend({
    reason: z.string().trim().min(1).max(1000),
  }),
} as const;
type ReadPage = z.output<typeof page>;
type Lease = CheckoutView & {
  runId: string;
  requestKey: string;
  targetRef: string;
  repositoryDigest: string;
  paths: string[];
  profiles: string[];
  budget?: RunBudget;
  integratedCommit?: string;
  integratedHead?: string;
  pending?: {
    action: string;
    key: string;
    commit: string;
    before: string;
    changeDigest: string;
    index?: string;
  };
};
type TestReceipt = {
  id: string;
  profileId: string;
  head: string;
  platform: string;
  state: string;
  durationMs: number;
  output: string;
  exitCode: number | null;
  changeDigest: string;
  candidate: boolean;
  decisionId?: string;
  costMicros?: number;
  budgetReceipt?: string;
  budgetState?: "reserving" | "held" | "settled" | "released";
};
type Snapshot = {
  tree: string;
  index: string;
  head: string;
  changeDigest: string;
  paths: string[];
  dirty: boolean;
  files: string[];
};
type Body = { body: string };
const failed = (message: string): never => {
  throw new WorkError("checkout_unavailable", message);
};
const sha = (body: Buffer | string) =>
  createHash("sha256").update(body).digest("hex");
const privateEnv = () => {
  const env: NodeJS.ProcessEnv = {};
  for (const key of [
    "PATH",
    "SystemRoot",
    "WINDIR",
    "COMSPEC",
    "TEMP",
    "TMP",
    "TMPDIR",
    "PATHEXT",
    "LANG",
    "LC_ALL",
  ])
    if (process.env[key]) env[key] = process.env[key];
  return env;
};
function validatePath(path: string) {
  if (
    !path ||
    isAbsolute(path) ||
    /[\\:\p{Cc}]/u.test(path) ||
    path
      .split("/")
      .some(
        (part) =>
          !part ||
          part === "." ||
          part === ".." ||
          /^\.git(?:[ .]|$)/iu.test(part),
      )
  )
    failed("An unsupported path or repository boundary was found.");
}
function permitted(paths: string[], entry: string) {
  validatePath(entry);
  return paths.some(
    (path) => path === "." || entry === path || entry.startsWith(`${path}/`),
  );
}
function safeFile(directory: string, path: string, missing = false) {
  validatePath(path);
  let current = directory;
  for (const component of path.split("/")) {
    current = join(current, component);
    const stat = lstatSync(current, { throwIfNoEntry: false });
    if (!stat && missing) return current;
    if (
      !stat ||
      stat.isSymbolicLink() ||
      physicalPath(current) !== current ||
      (!stat.isDirectory() && (!stat.isFile() || stat.nlink !== 1))
    )
      failed("Files must be regular files inside the leased checkout.");
  }
  return current;
}
function lines(value: string) {
  return value.split("\0").filter(Boolean);
}
function bounded<T>(items: T[], input: ReadPage) {
  const offset = Number(input.cursor ?? 0);
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > items.length)
    conflict("Refresh the checkout listing.");
  return {
    items: items.slice(offset, offset + input.limit),
    nextCursor:
      offset + input.limit < items.length ? String(offset + input.limit) : null,
  };
}
function redact(value: string, root: string) {
  return value
    .split(root)
    .join("<checkout>")
    .replace(
      /(?:authorization|password|credential|api[_-]?key|token|secret)\s*[:=]\s*[^\r\n]*/giu,
      "[redacted]",
    )
    .slice(-32_768);
}

export class CheckoutOwner {
  private readonly db;
  private readonly home: string;
  private readonly profile: RepositoryProfile;
  private readonly root: string;
  constructor(private readonly options: CoordinatorOptions) {
    this.profile = options.repository ?? failed("No repository is enrolled.");
    if (
      !isAbsolute(this.profile.directory) ||
      this.profile.repositoryId !== options.binding.repositoryId
    )
      failed("The repository enrollment does not match this project.");
    this.root = physicalPath(this.profile.directory);
    this.db = openPrivateDatabase(options.directory, "work-checkouts.sqlite3");
    this.db.pragma("busy_timeout = 5000");
    this.db.pragma("synchronous = FULL");
    this.db.pragma("journal_mode = WAL");
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS leases(id TEXT PRIMARY KEY,request TEXT UNIQUE,body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS checks(lease TEXT,key TEXT,body TEXT NOT NULL,PRIMARY KEY(lease,key));
      CREATE TABLE IF NOT EXISTS locks(resource TEXT PRIMARY KEY,pid INTEGER,nonce TEXT);
      CREATE TABLE IF NOT EXISTS checkout_file_writes(lease TEXT,key TEXT,PRIMARY KEY(lease,key));
      CREATE TABLE IF NOT EXISTS checkout_effects(lease TEXT,key TEXT,digest TEXT NOT NULL,body TEXT,PRIMARY KEY(lease,key));
      CREATE TABLE IF NOT EXISTS reviews(lease TEXT,digest TEXT,body TEXT NOT NULL,PRIMARY KEY(lease,digest));
    `);
    this.home = join(physicalPath(options.directory), "worktrees");
    mkdirSync(this.home, { recursive: true, mode: 0o700 });
    if (
      physicalPath(this.home) !== this.home ||
      (!relative(this.root, this.home).startsWith(`..${sep}`) &&
        !isAbsolute(relative(this.root, this.home)))
    )
      failed("Use a private worktree root outside the enrolled project.");
  }
  close() {
    this.db.close();
  }
  private async git(
    cwd: string,
    args: string[],
    env: NodeJS.ProcessEnv = {},
    archive = false,
  ) {
    try {
      const response = await execute(
        "git",
        [
          "--no-pager",
          "--literal-pathspecs",
          "-c",
          `core.hooksPath=${join(this.home, "disabled-hooks")}`,
          "-c",
          "core.fsmonitor=false",
          "-c",
          "submodule.recurse=false",
          "-c",
          "user.name=Conductor Work",
          "-c",
          "user.email=work@localhost",
          ...args,
        ],
        {
          cwd,
          env: {
            ...privateEnv(),
            GIT_CONFIG_NOSYSTEM: "1",
            GIT_CONFIG_GLOBAL:
              process.platform === "win32" ? "NUL" : "/dev/null",
            GIT_TERMINAL_PROMPT: "0",
            GIT_NO_REPLACE_OBJECTS: "1",
            GIT_ALLOW_PROTOCOL: "",
            ...env,
          },
          encoding: "buffer",
          timeout: 60_000,
          maxBuffer: 8 * 1024 * 1024,
          windowsHide: true,
        },
      );
      if (archive) return response.stdout.toString("base64");
      const output = response.stdout.toString("utf8");
      if (!Buffer.from(output).equals(response.stdout))
        failed("An unsupported file name or encoding requires local review.");
      return output.replace(/\r?\n$/u, "");
    } catch {
      throw new WorkError(
        "git_failed",
        "The local Git operation failed. Inspect the retained checkout before retrying.",
      );
    }
  }
  // Renewal can refresh evidence while a foreground command arrives. Queue
  // only within this owner. Other hosts must still acquire the SQLite lock.
  private readonly queue = new Map<string, Promise<void>>();
  private async locked<T>(resource: string, run: () => Promise<T>) {
    const prior = this.queue.get(resource) ?? Promise.resolve();
    const operation = prior.then(() => this.withLock(resource, run));
    const done = operation.then(
      () => {},
      () => {},
    );
    this.queue.set(resource, done);
    try {
      return await operation;
    } finally {
      if (this.queue.get(resource) === done) this.queue.delete(resource);
    }
  }
  private async withLock<T>(resource: string, run: () => Promise<T>) {
    if (!this.options.isActive()) conflict("The binding changed.");
    const nonce = randomUUID();
    this.db
      .transaction(() => {
        const lock = this.db
          .prepare<[string], { pid: number }>(
            "SELECT pid FROM locks WHERE resource=?",
          )
          .get(resource);
        if (lock) {
          let alive = true;
          try {
            process.kill(lock.pid, 0);
          } catch (error) {
            alive = !(
              error instanceof Error &&
              "code" in error &&
              error.code === "ESRCH"
            );
          }
          if (alive) conflict("The development workspace is busy.");
        }
        this.db
          .prepare("INSERT OR REPLACE INTO locks VALUES(?,?,?)")
          .run(resource, process.pid, nonce);
      })
      .immediate();
    try {
      return await run();
    } finally {
      this.db
        .prepare("DELETE FROM locks WHERE resource=? AND nonce=?")
        .run(resource, nonce);
    }
  }
  private parent(lease: Lease) {
    return join(this.home, lease.leaseId);
  }
  private read(requestKey: string): Lease | undefined {
    const row = this.db
      .prepare<[string], Body>("SELECT body FROM leases WHERE request=?")
      .get(requestKey);
    return row ? JSON.parse(row.body) : undefined;
  }
  private save(lease: Lease) {
    this.db
      .prepare(
        "INSERT INTO leases VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body",
      )
      .run(lease.leaseId, lease.requestKey, JSON.stringify(lease));
  }
  private finish<T>(lease: Lease, key: string, response: T): T {
    this.db
      .transaction(() => {
        this.save(lease);
        if (
          !this.db
            .prepare(
              "UPDATE checkout_effects SET body=? WHERE lease=? AND key=? AND body IS NULL",
            )
            .run(JSON.stringify(response), lease.leaseId, key).changes
        )
          conflict();
      })
      .immediate();
    return response;
  }
  private view(lease: Lease): CheckoutView {
    const {
      leaseId,
      generation,
      repositoryId,
      branch,
      baseCommit,
      head,
      state,
      changeDigest,
    } = lease;
    return {
      leaseId,
      generation,
      repositoryId,
      branch,
      baseCommit,
      head,
      state,
      changeDigest,
    };
  }
  async pin(): Promise<RepositoryPin> {
    const { repositoryId, targetRef } = this.profile;
    if (
      physicalPath(this.profile.directory) !== this.root ||
      physicalPath(
        await this.git(this.root, ["rev-parse", "--show-toplevel"]),
      ) !== this.root
    )
      conflict("The enrolled repository moved.");
    await this.git(this.root, ["check-ref-format", targetRef]);
    const common = physicalPath(
      await this.git(this.root, [
        "rev-parse",
        "--path-format=absolute",
        "--git-common-dir",
      ]),
    );
    const stat = statSync(common);
    const repositoryDigest = canonicalDigest([
      this.profile,
      this.root,
      common,
      stat.dev,
      stat.ino,
    ]);
    const baseCommit = hash.parse(
      await this.git(this.root, [
        "rev-parse",
        "--verify",
        `${targetRef}^{commit}`,
      ]),
    );
    return { repositoryDigest, baseCommit, repositoryId, targetRef };
  }
  private readonly guards = new WeakMap<Lease, () => void>();
  private guard(lease: Lease) {
    if (!this.options.isActive()) conflict("The binding changed.");
    this.guards.get(lease)?.();
  }
  private async permit(
    lease: Lease,
    operation: string,
    extra: Record<string, string | number | boolean> = {},
  ) {
    if (!this.options.isActive()) conflict("The binding changed.");
    if (operation !== "work.change.inspect") this.guard(lease);
    const decision = await this.options.authorize(operation, {
      repository_id: lease.repositoryId,
      base_commit: lease.baseCommit,
      head_commit: lease.head,
      lease_id: lease.leaseId,
      lease_generation: lease.generation,
      scope_digest: canonicalDigest(lease.paths),
      run_id: lease.runId,
      target_ref: lease.targetRef,
      ...extra,
    });
    if (!this.options.isActive()) conflict("The binding changed.");
    if (operation !== "work.change.inspect") this.guard(lease);
    return decision;
  }
  private async verify(lease: Lease) {
    const path = this.parent(lease);
    if (
      lease.state === "released" ||
      !existsSync(path) ||
      physicalPath(path) !== path ||
      physicalPath(this.home) !== this.home ||
      lease.repositoryDigest !== (await this.pin()).repositoryDigest
    )
      conflict("Restore or reconcile the original checkout lease.");
    const common = async (cwd: string) =>
      physicalPath(
        await this.git(cwd, [
          "rev-parse",
          "--path-format=absolute",
          "--git-common-dir",
        ]),
      );
    if (
      (await common(path)) !== (await common(this.root)) ||
      physicalPath(await this.git(path, ["rev-parse", "--show-toplevel"])) !==
        path ||
      (await this.git(path, ["symbolic-ref", "HEAD"])) !==
        `refs/heads/${lease.branch}`
    )
      conflict("The physical checkout or task branch changed.");
    const head = await this.git(path, ["rev-parse", "HEAD"]);
    if (head !== lease.head) {
      if (lease.pending?.action !== "commit" || lease.pending.commit !== head)
        conflict("The checkout head changed outside the reviewed operation.");
      lease.head = head;
      this.save(lease);
    }
    return path;
  }
  async prepare(
    runId: string,
    member: MemberExecution,
    baseCommit: string,
    budget?: RunBudget,
    guard?: () => void,
  ) {
    return this.locked(member.requestKey, async () => {
      const pin = await this.pin();
      if (
        pin.repositoryDigest !== member.repositoryDigest ||
        pin.baseCommit !== baseCommit ||
        !this.profile.runtimeIsolation
      )
        conflict("Review the changed repository, runtime or target revision.");
      const leaseId = randomUUID();
      const lease: Lease = this.read(member.requestKey) ?? {
        ...pin,
        baseCommit,
        runId,
        requestKey: member.requestKey,
        leaseId,
        generation: member.generation,
        branch: `work-manager/${leaseId}`,
        head: baseCommit,
        state: "creating",
        paths: member.allowedPaths ?? [],
        profiles: member.testProfiles ?? [],
        budget,
      };
      if (
        !lease.paths.length ||
        lease.runId !== runId ||
        lease.baseCommit !== baseCommit ||
        lease.generation !== member.generation
      )
        conflict();
      if (guard) this.guards.set(lease, guard);
      for (const entry of lease.paths) if (entry !== ".") validatePath(entry);
      // Only the local identity is retained before approval. No Git operation
      // may create a branch or worktree until this exact request is allowed.
      if (lease.state === "creating") this.save(lease);
      await this.permit(lease, "work.checkout.create", {
        work_item_id: member.workItemId,
      });
      if (lease.state === "creating") {
        const path = this.parent(lease);
        if (!existsSync(path)) {
          const existing = await this.git(this.root, [
            "branch",
            "--list",
            lease.branch,
            "--format=%(objectname)",
          ]);
          if (existing && existing !== lease.baseCommit)
            conflict("The private branch already exists at another revision.");
          this.guard(lease);
          await this.git(this.root, [
            "worktree",
            "add",
            ...(existing
              ? [path, lease.branch]
              : ["-b", lease.branch, path, lease.baseCommit]),
          ]);
        }
        await this.verify(lease);
        lease.state = "leased";
        this.save(lease);
      }
      return {
        checkout: this.view(lease),
        directory: await this.verify(lease),
      };
    });
  }
  async workspace(member: MemberExecution) {
    const lease = this.read(member.requestKey);
    if (
      !lease ||
      lease.leaseId !== member.checkout?.leaseId ||
      lease.generation !== member.generation
    )
      conflict("The attempt has no matching checkout.");
    return this.verify(lease);
  }
  private async snapshot(lease: Lease): Promise<Snapshot> {
    const cwd = await this.verify(lease);
    const files = lines(
      await this.git(cwd, [
        "ls-files",
        "--cached",
        "--others",
        "--exclude-standard",
        "-z",
      ]),
    );
    const index = await this.git(cwd, ["write-tree"]);
    const paths = lines(
      await this.git(cwd, [
        "diff",
        "--name-only",
        "--no-renames",
        "-z",
        lease.baseCommit,
        "--",
      ]),
    );
    const untracked = lines(
      await this.git(cwd, ["ls-files", "--others", "--exclude-standard", "-z"]),
    );
    const staged = lines(
      await this.git(cwd, [
        "diff",
        "--cached",
        "--name-only",
        "--no-renames",
        "-z",
        lease.baseCommit,
        "--",
      ]),
    );
    for (const entry of new Set([...paths, ...staged, ...untracked])) {
      if (!permitted(lease.paths, entry))
        failed("Unexpected changes are outside the approved file scope.");
      safeFile(cwd, entry, true);
    }
    const overlay = join(this.home, `${randomUUID()}.index`);
    const env = { GIT_INDEX_FILE: overlay };
    let tree: string;
    try {
      await this.git(cwd, ["read-tree", lease.head], env);
      await this.git(cwd, ["add", "-A", "--", "."], env);
      tree = await this.git(cwd, ["write-tree"], env);
    } finally {
      await rm(overlay, { force: true });
    }
    const changed = lines(
      await this.git(cwd, [
        "diff",
        "--name-only",
        "--no-renames",
        "-z",
        lease.baseCommit,
        tree,
      ]),
    );
    for (const entry of changed)
      if (!permitted(lease.paths, entry))
        failed("A staged path is outside the approved file scope.");
    for (const snapshot of [tree, index]) {
      const modes = lines(
        await this.git(cwd, [
          "diff",
          "--raw",
          "--no-renames",
          "-z",
          lease.baseCommit,
          snapshot,
        ]),
      );
      if (
        modes.some((line) =>
          /^:(?:120000|160000) |^:\d{6} (?:120000|160000) /u.test(line),
        )
      )
        failed("Symlinks and nested repositories require separate review.");
    }
    const original = await this.git(cwd, ["rev-parse", "HEAD^{tree}"]);
    const dirty = tree !== original || index !== original;
    const changeDigest = canonicalDigest([
      lease.repositoryDigest,
      lease.baseCommit,
      lease.head,
      tree,
      index,
    ]);
    const snapshot = {
      tree,
      index,
      head: lease.head,
      changeDigest,
      paths: [...new Set([...changed, ...staged])].sort(),
      dirty,
      files: files.filter((entry) => permitted(lease.paths, entry)),
    };
    // Raw staged and overlay patches survive pruning of unreachable index trees.
    // Keep them in the private owner journal, outside the agent checkout.
    const retained = this.db
      .prepare("SELECT 1 FROM reviews WHERE lease=? AND digest=?")
      .get(lease.leaseId, changeDigest);
    const patch = async (revision: string) =>
      this.git(
        cwd,
        [
          "diff",
          "--binary",
          "--full-index",
          "--no-renames",
          "--no-textconv",
          "--no-ext-diff",
          lease.baseCommit,
          revision,
          "--",
        ],
        {},
        true,
      );
    const archive = retained
      ? undefined
      : JSON.stringify({
          ...snapshot,
          files: undefined,
          baseCommit: lease.baseCommit,
          patch: await patch(tree),
          stagedPatch: index === tree ? null : await patch(index),
        });
    lease.changeDigest = changeDigest;
    this.db
      .transaction(() => {
        if (archive)
          this.db
            .prepare("INSERT OR IGNORE INTO reviews VALUES(?,?,?)")
            .run(lease.leaseId, changeDigest, archive);
        this.save(lease);
      })
      .immediate();
    return snapshot;
  }
  private checks(lease: Lease) {
    return this.db
      .prepare<[string], Body>(
        "SELECT body FROM checks WHERE lease=? ORDER BY rowid DESC",
      )
      .all(lease.leaseId)
      .map((row) => JSON.parse(row.body) as TestReceipt);
  }
  private recordCheck(lease: Lease, key: string, receipt: TestReceipt) {
    this.db
      .prepare(
        "INSERT INTO checks VALUES(?,?,?) ON CONFLICT(lease,key) DO UPDATE SET body=excluded.body",
      )
      .run(lease.leaseId, key, JSON.stringify(receipt));
  }
  private async charge(
    lease: Lease,
    key: string,
    receipt: TestReceipt,
    action: "reserve" | "check" | "settle" | "release",
  ) {
    if (!receipt.costMicros) return;
    if (!lease.budget || !this.options.budget || !receipt.decisionId)
      return failed("No trusted meter is configured for this test profile.");
    if (action === "reserve") {
      receipt.budgetState = "reserving";
      this.recordCheck(lease, key, receipt);
    }
    const response = await this.options.budget(action, {
      ...lease.budget,
      requestKey: `test.${canonicalDigest([lease.leaseId, key])}`,
      testProfileId: receipt.profileId,
      forecastMicros: receipt.costMicros,
      receiptId: receipt.budgetReceipt,
      ...(action === "settle" && {
        test: {
          profileId: receipt.profileId,
          receiptId: receipt.id,
          decisionId: receipt.decisionId,
          costMicros: receipt.costMicros,
        },
      }),
    });
    receipt.budgetReceipt = response.receiptId;
    receipt.budgetState =
      action === "settle"
        ? "settled"
        : action === "release"
          ? "released"
          : "held";
    this.recordCheck(lease, key, receipt);
  }
  private async reconcileChecks(lease: Lease) {
    for (const row of this.db
      .prepare<[string], Body & { key: string }>(
        "SELECT key,body FROM checks WHERE lease=? AND json_extract(body,'$.budgetState') IN ('reserving','held')",
      )
      .all(lease.leaseId)) {
      const receipt = JSON.parse(row.body) as TestReceipt;
      if (receipt.budgetState === "reserving") {
        if (!lease.budget || !this.options.recoverBudget)
          conflict("Reconcile the interrupted test reservation.");
        const recovered = await this.options.recoverBudget({
          ...lease.budget,
          requestKey: `test.${canonicalDigest([lease.leaseId, row.key])}`,
          testProfileId: receipt.profileId,
          forecastMicros: receipt.costMicros,
        });
        if (recovered.state === "settled")
          conflict("Reconcile the test receipt before continuing.");
        if (recovered.state === "absent") {
          delete receipt.budgetState;
          this.recordCheck(lease, row.key, receipt);
          continue;
        }
        receipt.budgetReceipt = recovered.receiptId;
        receipt.budgetState = recovered.state;
        receipt.state = "not_started";
        this.recordCheck(lease, row.key, receipt);
        if (recovered.state === "released") continue;
      }
      // The launch intent is persisted as uncertain before the process can start.
      // An abandoned admission under the recovered exclusive lock never launched.
      if (receipt.state === "admitting" || receipt.state === "not_started") {
        receipt.state = "not_started";
        this.recordCheck(lease, row.key, receipt);
        await this.charge(lease, row.key, receipt, "release");
      } else if (
        ["passed", "failed", "timeout", "stale"].includes(receipt.state)
      )
        await this.charge(lease, row.key, receipt, "settle");
    }
  }
  private async test(
    lease: Lease,
    profileId: string,
    key: string,
    head: string,
    changeDigest: string,
    directory: string,
    candidate = false,
  ) {
    const profile = Object.hasOwn(this.profile.profiles, profileId)
      ? this.profile.profiles[profileId]
      : undefined;
    if (
      !profile ||
      !lease.profiles.includes(profileId) ||
      !isAbsolute(profile.executable) ||
      !this.profile.runtimeIsolation
    )
      throw new WorkError(
        "denied",
        "This check is not enrolled for the current isolated runtime.",
      );
    const existing = this.db
      .prepare<[string, string], Body>(
        "SELECT body FROM checks WHERE lease=? AND key=?",
      )
      .get(lease.leaseId, key);
    const receipt: TestReceipt = existing
      ? JSON.parse(existing.body)
      : {
          id: randomUUID(),
          profileId,
          head,
          platform: process.platform,
          state: "admitting",
          durationMs: 0,
          output: "",
          exitCode: null,
          changeDigest,
          candidate,
          costMicros: profile.costMicros,
        };
    if (
      receipt.head !== head ||
      receipt.changeDigest !== changeDigest ||
      receipt.profileId !== profileId ||
      receipt.candidate !== candidate
    )
      conflict();
    if (receipt.state !== "admitting") {
      if (receipt.budgetState === "held" && receipt.state !== "uncertain")
        await this.charge(
          lease,
          key,
          receipt,
          receipt.state === "not_started" ? "release" : "settle",
        );
      return receipt;
    }
    this.recordCheck(lease, key, receipt);
    const facts = {
      test_profile_id: profileId,
      change_digest: changeDigest,
      tested_head: head,
      operation_digest: canonicalDigest(
        `test.${canonicalDigest([lease.leaseId, key])}`,
      ),
      timeout_ms: profile.timeoutMs,
      test_receipt_id: receipt.id,
      ...(lease.budget && { work_item_id: lease.budget.workItemId }),
      ...(profile.costMicros && { cost_micros: profile.costMicros }),
    };
    receipt.decisionId = await this.permit(lease, "work.test.run", facts);
    try {
      if (!receipt.budgetReceipt)
        await this.charge(lease, key, receipt, "reserve");
      this.guard(lease);
      await this.charge(lease, key, receipt, "check");
      if (
        !this.options.isActive() ||
        (!candidate &&
          (await this.snapshot(lease)).changeDigest !== changeDigest) ||
        (candidate &&
          ((await this.git(directory, ["rev-parse", "HEAD"])) !== head ||
            (await this.git(directory, [
              "status",
              "--porcelain",
              "--untracked-files=all",
            ]))))
      )
        conflict("Review the changed checkout before testing.");
      this.guard(lease);
    } catch (error) {
      if (receipt.budgetState === "held") {
        receipt.state = "not_started";
        this.recordCheck(lease, key, receipt);
        await this.charge(lease, key, receipt, "release");
      }
      throw error;
    }
    const started = Date.now();
    receipt.state = "uncertain";
    this.recordCheck(lease, key, receipt);
    try {
      const result = await execute(profile.executable, profile.args, {
        cwd: directory,
        env: privateEnv(),
        timeout: profile.timeoutMs,
        windowsHide: true,
        maxBuffer: 512 * 1024,
        killSignal: "SIGKILL",
      });
      receipt.exitCode = 0;
      receipt.state = "passed";
      receipt.output = redact(`${result.stdout}\n${result.stderr}`, directory);
    } catch (error) {
      const failure = error as {
        code?: number | string;
        killed?: boolean;
        stdout?: string;
        stderr?: string;
      };
      receipt.exitCode = typeof failure.code === "number" ? failure.code : null;
      receipt.state = ["ENOENT", "EACCES", "ENOTDIR", "ENOEXEC"].includes(
        String(failure.code),
      )
        ? "not_started"
        : failure.killed
          ? "timeout"
          : typeof failure.code === "number"
            ? "failed"
            : "uncertain";
      receipt.output = redact(
        `${failure.stdout ?? ""}\n${failure.stderr ?? ""}`,
        directory,
      );
    }
    receipt.durationMs = Date.now() - started;
    if (receipt.state === "uncertain" || receipt.state === "not_started") {
      this.recordCheck(lease, key, receipt);
      if (receipt.state === "not_started")
        await this.charge(lease, key, receipt, "release");
      return receipt;
    }
    if (
      !candidate &&
      (await this.snapshot(lease)).changeDigest !== changeDigest
    )
      receipt.state = "stale";
    if (
      candidate &&
      ((await this.git(directory, [
        "status",
        "--porcelain",
        "--untracked-files=all",
      ])) ||
        (await this.git(directory, ["rev-parse", "HEAD"])) !== head)
    )
      receipt.state = "stale";
    this.recordCheck(lease, key, receipt);
    await this.charge(lease, key, receipt, "settle");
    return receipt;
  }
  private async integration(lease: Lease, snapshot: Snapshot) {
    const pin = await this.pin();
    const conflicts: string[] = [];
    const commits = (
      await this.git(this.root, [
        "rev-list",
        "--reverse",
        `${lease.baseCommit}..${lease.head}`,
      ])
    )
      .split("\n")
      .filter(Boolean);
    const occupied = lines(
      await this.git(this.root, ["worktree", "list", "--porcelain", "-z"]),
    ).includes(`branch ${lease.targetRef}`);
    if (!commits.length) conflicts.push("no_commits");
    if (occupied) conflicts.push("target_checked_out");
    if (snapshot.dirty) conflicts.push("uncommitted_changes");
    const checks = this.checks(lease);
    if (
      !lease.profiles.length ||
      lease.profiles.some(
        (id) =>
          checks.find(
            (check) =>
              !check.candidate &&
              check.profileId === id &&
              check.changeDigest === snapshot.changeDigest,
          )?.state !== "passed",
      )
    )
      conflicts.push("checks_required");
    let tree: string | undefined;
    if (!conflicts.length) {
      try {
        tree = hash.parse(
          await this.git(this.root, [
            "merge-tree",
            "--write-tree",
            pin.baseCommit,
            lease.head,
          ]),
        );
      } catch {
        conflicts.push("merge_conflict");
      }
    }
    return {
      targetRef: lease.targetRef,
      targetHead: pin.baseCommit,
      head: lease.head,
      commits,
      requiredChecks: lease.profiles,
      conflicts,
      changeDigest: snapshot.changeDigest,
      allowedActions: conflicts.length ? [] : ["integrate"],
      tree,
    };
  }
  private async integrate(
    lease: Lease,
    snapshot: Snapshot,
    input: z.output<(typeof checkoutActions)["attempts.integrate"]>,
  ) {
    return this.locked(
      canonicalDigest([lease.repositoryDigest, lease.targetRef]),
      async () => {
        const pending = lease.pending;
        if (
          pending?.action === "integrate" &&
          pending.key === input.operationKey &&
          (await this.pin()).baseCommit === pending.commit
        ) {
          lease.integratedCommit = pending.commit;
          lease.integratedHead = lease.head;
          delete lease.pending;
          return this.finish(lease, input.operationKey, {
            integratedCommit: lease.integratedCommit,
          });
        }
        const preview = await this.integration(lease, snapshot);
        if (
          !preview.tree ||
          preview.conflicts.length ||
          preview.targetHead !== input.targetHead ||
          preview.changeDigest !== input.changeDigest
        )
          conflict("The target, reviewed change or required checks changed.");
        const facts = {
          target_head: input.targetHead,
          change_digest: input.changeDigest,
          required_checks_passed: true,
          verification_digest: canonicalDigest(
            this.checks(lease).filter(
              (check) =>
                !check.candidate && check.changeDigest === input.changeDigest,
            ),
          ),
        };
        await this.permit(lease, "work.change.integrate", facts);
        const commit =
          pending?.key === input.operationKey
            ? pending.commit
            : await this.git(this.root, [
                "commit-tree",
                preview.tree,
                "-p",
                preview.targetHead,
                "-p",
                lease.head,
                "-m",
                `Integrate reviewed Work change ${lease.leaseId}`,
              ]);
        lease.pending = {
          action: "integrate",
          key: input.operationKey,
          commit,
          before: preview.targetHead,
          changeDigest: input.changeDigest,
        };
        this.save(lease);
        const path = join(
          this.home,
          `candidate-${sha(input.operationKey + lease.leaseId)}`,
        );
        this.guard(lease);
        if (!existsSync(path))
          await this.git(this.root, [
            "worktree",
            "add",
            "--detach",
            path,
            commit,
          ]);
        if (
          physicalPath(path) !== path ||
          (await this.git(path, ["rev-parse", "HEAD"])) !== commit ||
          (await this.git(path, [
            "status",
            "--porcelain",
            "--untracked-files=all",
          ]))
        )
          conflict("Inspect the retained integration candidate.");
        const candidateReceipts: string[] = [];
        for (const id of lease.profiles) {
          const check = await this.test(
            lease,
            id,
            canonicalDigest([input.operationKey, id]),
            commit,
            input.changeDigest,
            path,
            true,
          );
          candidateReceipts.push(check.id);
          if (check.state !== "passed")
            conflict(
              "The integration candidate failed verification. Both branches were retained.",
            );
        }
        await this.permit(lease, "work.change.integrate", {
          ...facts,
          candidate_commit: commit,
          verification_digest: canonicalDigest([
            facts.verification_digest,
            commit,
            candidateReceipts,
          ]),
        });
        const current = await this.integration(
          lease,
          await this.snapshot(lease),
        );
        if (
          current.tree !== preview.tree ||
          current.targetHead !== preview.targetHead ||
          current.changeDigest !== input.changeDigest
        )
          conflict("Review the moved target or changed task branch.");
        this.guard(lease);
        await this.git(this.root, [
          "update-ref",
          lease.targetRef,
          commit,
          input.targetHead,
        ]);
        lease.integratedCommit = commit;
        lease.integratedHead = lease.head;
        delete lease.pending;
        const receipt = this.finish(lease, input.operationKey, {
          integratedCommit: commit,
        });
        this.guard(lease);
        await this.git(this.root, ["worktree", "remove", path]);
        return receipt;
      },
    );
  }
  private async file(
    lease: Lease,
    entry: string,
    editable: boolean,
    content: boolean,
  ) {
    const path = safeFile(this.parent(lease), entry);
    const size = statSync(path).size;
    const fileId = canonicalDigest([lease.leaseId, entry]);
    if (size > 1024 * 1024)
      return {
        fileId,
        path: entry,
        truncated: true,
        digest: "",
        editable: false,
      };
    const body = await readFile(path);
    const binary =
      body.includes(0) || !Buffer.from(body.toString("utf8")).equals(body);
    return {
      fileId,
      path: entry,
      digest: sha(body),
      binary,
      editable: editable && !binary,
      content: content && !binary ? body.toString("utf8") : undefined,
    };
  }
  private async cleanup(
    lease: Lease,
    member: MemberExecution,
    input: z.output<(typeof checkoutActions)["attempts.cleanup"]>,
  ) {
    await this.permit(lease, "work.checkout.cleanup", {
      reason_digest: sha(input.reason),
    });
    const cwd = this.parent(lease);
    if (lease.state === "released")
      return this.finish(lease, input.operationKey, this.view(lease));
    if (lease.state !== "cleaning" || existsSync(cwd)) {
      const verify = async () => {
        const snapshot = await this.snapshot(lease);
        if (
          snapshot.dirty ||
          (await this.git(cwd, [
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
          ])) ||
          lease.integratedHead !== lease.head ||
          !lease.integratedCommit
        )
          conflict(
            "The checkout contains retained work, failed checks or unmerged history.",
          );
        await this.git(this.root, [
          "merge-base",
          "--is-ancestor",
          lease.head,
          lease.targetRef,
        ]);
        this.guard(lease);
      };
      await verify();
      if (member.targetKind === "agent") {
        await releaseCheckoutWorker(
          this.options,
          member,
          lease.runId,
          cwd,
          () => this.guard(lease),
        );
        // The owner handoff crosses a process boundary. Recheck the lease,
        // branch head and clean tree before allowing Git to remove anything.
        await verify();
      }
      lease.state = "cleaning";
      this.save(lease);
      await this.git(this.root, ["worktree", "remove", cwd]);
    }
    if (
      await this.git(this.root, [
        "branch",
        "--list",
        lease.branch,
        "--format=%(objectname)",
      ])
    ) {
      this.guard(lease);
      await this.git(this.root, [
        "update-ref",
        "-d",
        `refs/heads/${lease.branch}`,
        lease.head,
      ]);
    }
    lease.state = "released";
    return this.finish(lease, input.operationKey, this.view(lease));
  }
  private usage(lease: Lease) {
    const observations = this.checks(lease);
    return {
      testCostMicros: observations.reduce(
        (sum, check) =>
          sum + (check.budgetState === "settled" ? (check.costMicros ?? 0) : 0),
        0,
      ),
      testReceiptIds: observations.map((check) => check.id),
      testHolds: observations.filter(
        (check) =>
          ["held", "reserving"].includes(check.budgetState ?? "") ||
          check.state === "uncertain",
      ).length,
    };
  }
  async reconcile(member: MemberExecution) {
    return this.locked(member.requestKey, async () => {
      const lease = this.read(member.requestKey);
      if (!lease || lease.leaseId !== member.checkout?.leaseId) conflict();
      await this.reconcileChecks(lease);
      return this.usage(lease);
    });
  }
  async complete<T>(member: MemberExecution, apply: () => Promise<T>) {
    return this.locked(member.requestKey, async () => {
      const lease = this.read(member.requestKey);
      if (!lease || lease.leaseId !== member.checkout?.leaseId) conflict();
      const evidence = await this.reviewEvidence(lease);
      if (
        !evidence.passed ||
        member.integratedCommit !== evidence.integratedCommit ||
        canonicalDigest([evidence.changeDigest, evidence.artifacts]) !==
          member.evidenceDigest
      )
        conflict(
          "Review changed checks and edits before completing this work.",
        );
      return apply();
    });
  }
  async evidence(member: MemberExecution) {
    const lease = this.read(member.requestKey);
    if (!lease) return undefined;
    return this.locked(member.requestKey, async () =>
      this.reviewEvidence(lease),
    );
  }
  private async reviewEvidence(lease: Lease) {
    await this.reconcileChecks(lease);
    const snapshot = await this.snapshot(lease);
    const observations = this.checks(lease);
    const checks = observations.filter(
      (check) =>
        !check.candidate && check.changeDigest === snapshot.changeDigest,
    );
    const history = observations.filter(
      (check) =>
        ["passed", "failed", "timeout", "stale"].includes(check.state) &&
        check.budgetState !== "held",
    );
    return {
      ...this.usage(lease),
      checkout: this.view(lease),
      changeDigest: snapshot.changeDigest,
      changedPaths: snapshot.paths,
      integratedCommit:
        lease.integratedHead === lease.head && !snapshot.dirty
          ? lease.integratedCommit
          : undefined,
      passed:
        !this.checks(lease).some(
          (check) =>
            check.state === "uncertain" || check.budgetState === "held",
        ) &&
        lease.profiles.every(
          (id) =>
            checks.find((row) => row.profileId === id)?.state === "passed",
        ),
      artifacts: history.map((check) => ({
        id: check.id,
        digest: canonicalDigest(check),
        passed: check.state === "passed",
      })),
    };
  }
  async execute(
    action: keyof typeof checkoutActions,
    raw: unknown,
    member: MemberExecution,
    guard?: () => void,
  ) {
    const request = checkoutActions[action].parse(raw);
    return this.locked(member.requestKey, async () => {
      const lease = this.read(member.requestKey);
      if (
        !lease ||
        lease.runId !== request.runId ||
        member.attemptId !== request.attemptId ||
        lease.generation !== member.generation ||
        lease.leaseId !== member.checkout?.leaseId
      )
        conflict("The attempt has no matching checkout lease.");
      if (guard) this.guards.set(lease, guard);
      if ("operationKey" in request && lease.state !== "released")
        this.guard(lease);
      await this.reconcileChecks(lease);
      let authorized = true;
      try {
        this.guard(lease);
      } catch {
        authorized = false;
      }
      const editable =
        authorized &&
        member.ownerSettled === true &&
        !member.closed &&
        member.state === "review" &&
        !this.checks(lease).some((check) => check.state === "uncertain");
      if ("operationKey" in request) {
        const pin = write.loose().parse(raw);
        if (
          pin.leaseId !== lease.leaseId ||
          pin.generation !== lease.generation ||
          pin.bindingRevision !== this.options.binding.bindingRevision
        )
          conflict();
        const digest = canonicalDigest([action, request]);
        const prior = this.db
          .prepare<[string, string], { digest: string; body: string | null }>(
            "SELECT digest,body FROM checkout_effects WHERE lease=? AND key=?",
          )
          .get(lease.leaseId, pin.operationKey);
        if (prior && prior.digest !== digest)
          conflict(
            "This operation already identifies a different checkout action.",
          );
        if (prior?.body) {
          const receipt = JSON.parse(prior.body) as Record<string, unknown>;
          await this.permit(lease, "work.change.inspect", {
            surface: action,
            page_digest: canonicalDigest(receipt),
          });
          return receipt;
        }
        if (
          pin.expectedHead !== lease.head &&
          !(
            lease.pending?.key === pin.operationKey &&
            lease.pending.commit === lease.head
          )
        )
          conflict("Refresh the current branch head.");
        this.guard(lease);
        if (!prior)
          this.db
            .prepare("INSERT INTO checkout_effects VALUES(?,?,?,NULL)")
            .run(lease.leaseId, pin.operationKey, digest);
        if (action === "attempts.cleanup") {
          if (
            !member.ownerSettled ||
            member.state !== "completed" ||
            this.checks(lease).some(
              (check) =>
                check.state === "uncertain" || check.budgetState === "held",
            )
          )
            conflict(
              "Settle the attempt and retain accepted evidence before cleanup.",
            );
          return this.cleanup(
            lease,
            member,
            checkoutActions["attempts.cleanup"].parse(raw),
          );
        }
        if (!editable)
          conflict("Wait for the executing owner to release the checkout.");
        if (
          lease.pending &&
          lease.pending.key !== pin.operationKey &&
          !(
            lease.pending.action === "integrate" &&
            (await this.pin()).baseCommit === lease.pending.before
          )
        )
          conflict("Recover the prior Git command first.");
      }
      const cwd = await this.verify(lease);
      await this.permit(lease, "work.change.inspect", {
        surface: action,
        page_digest: canonicalDigest(request),
      });
      if (action === "attempts.test-profiles")
        return bounded(
          lease.profiles.map((id) => ({
            id,
            name: id,
            costMicros: this.profile.profiles[id]?.costMicros,
          })),
          page.parse(raw),
        );
      if (action === "attempts.test-receipts")
        return bounded(
          this.checks(lease).map((check) => ({
            ...check,
            evidenceId: member.testEvidence?.[check.id],
          })),
          page.parse(raw),
        );
      const snapshot = await this.snapshot(lease);
      const allowedActions = editable
        ? [
            "save",
            "test",
            "commit",
            ...(member.integration ? ["integrate"] : []),
          ]
        : authorized && member.state === "completed"
          ? ["cleanup"]
          : [];
      switch (action) {
        case "attempts.changes": {
          const selection = bounded(snapshot.paths, page.parse(raw));
          let remaining = 1024 * 1024;
          const items = [];
          for (const path of selection.items) {
            const diff = await this.git(cwd, [
              "diff",
              "--no-ext-diff",
              "--no-textconv",
              "--no-renames",
              lease.baseCommit,
              snapshot.tree,
              "--",
              path,
            ]);
            const patch = diff.slice(0, Math.min(64 * 1024, remaining));
            remaining -= patch.length;
            items.push({
              fileId: canonicalDigest([lease.leaseId, path]),
              path,
              status: !diff
                ? "staged"
                : diff.includes("new file mode")
                  ? "added"
                  : diff.includes("deleted file mode")
                    ? "deleted"
                    : "modified",
              diff: patch,
              truncated: patch.length !== diff.length,
            });
          }
          return {
            ...this.view(lease),
            allowedActions,
            items,
            nextCursor: selection.nextCursor,
          };
        }
        case "attempts.files": {
          const input = checkoutActions[action].parse(raw);
          if (input.fileId) {
            const path = snapshot.files.find(
              (entry) =>
                canonicalDigest([lease.leaseId, entry]) === input.fileId,
            );
            if (!path) conflict("The requested file is unavailable.");
            return this.file(lease, path, editable, true);
          }
          const selected = bounded(
            snapshot.files.filter((entry) => existsSync(join(cwd, entry))),
            input,
          );
          return {
            ...selected,
            items: await Promise.all(
              selected.items.map((entry) =>
                this.file(lease, entry, editable, false),
              ),
            ),
          };
        }
        case "attempts.save": {
          const input = checkoutActions[action].parse(raw);
          const entry = snapshot.files.find(
            (entry) => canonicalDigest([lease.leaseId, entry]) === input.fileId,
          );
          if (!entry || Buffer.byteLength(input.content) > 1024 * 1024)
            conflict("The reviewed file cannot be edited.");
          await this.permit(lease, "work.change.edit", {
            file_id: input.fileId,
            change_digest: sha(input.content),
            file_digest: input.expectedDigest,
          });
          const saved = this.db
            .prepare(
              "SELECT 1 FROM checkout_file_writes WHERE lease=? AND key=?",
            )
            .get(lease.leaseId, input.operationKey);
          const resumeSave = !!saved;
          const file = await open(
            safeFile(cwd, entry),
            constants.O_RDWR | (constants.O_NOFOLLOW ?? 0),
          );
          try {
            const info = await file.stat();
            if (info.nlink !== 1 || !info.isFile() || info.size > 1024 * 1024)
              conflict("Review the changed file boundary before editing.");
            const before = await file.readFile();
            const body = Buffer.from(input.content);
            if (!resumeSave || !body.equals(before)) {
              if (
                sha(before) !== input.expectedDigest ||
                before.includes(0) ||
                !Buffer.from(before.toString()).equals(before)
              )
                conflict(
                  "The file changed or is binary. Compare before saving.",
                );
              this.db
                .prepare(
                  "INSERT OR IGNORE INTO checkout_file_writes VALUES(?,?)",
                )
                .run(lease.leaseId, input.operationKey);
              this.guard(lease);
              let offset = 0;
              while (offset < body.length) {
                const { bytesWritten } = await file.write(
                  body,
                  offset,
                  body.length - offset,
                  offset,
                );
                if (!bytesWritten)
                  failed("The file could not be written completely.");
                offset += bytesWritten;
              }
              await file.truncate(body.length);
              await file.sync();
            }
          } finally {
            await file.close();
          }
          await this.snapshot(lease);
          const result = await this.file(lease, entry, true, true);
          if (result.digest !== sha(input.content))
            conflict("The saved file changed before verification.");
          return this.finish(lease, input.operationKey, result);
        }
        case "attempts.test": {
          const input = checkoutActions[action].parse(raw);
          const receipt = await this.test(
            lease,
            input.profileId,
            input.operationKey,
            lease.head,
            snapshot.changeDigest,
            cwd,
          );
          return this.finish(lease, input.operationKey, receipt);
        }
        case "attempts.commit": {
          const input = checkoutActions[action].parse(raw);
          const pending =
            lease.pending?.key === input.operationKey
              ? lease.pending
              : undefined;
          if (
            !pending &&
            (!snapshot.dirty || input.changeDigest !== snapshot.changeDigest)
          )
            conflict("Review the current staged and unstaged changes.");
          if (!pending) {
            const staged = new Set(
              lines(
                await this.git(cwd, [
                  "diff",
                  "--cached",
                  "--no-renames",
                  "--name-only",
                  "-z",
                  "HEAD",
                ]),
              ),
            );
            const unstaged = lines(
              await this.git(cwd, [
                "diff",
                "--no-renames",
                "--name-only",
                "-z",
                snapshot.index,
                snapshot.tree,
              ]),
            );
            if (unstaged.some((path) => staged.has(path)))
              conflict(
                "Resolve overlapping staged and unstaged edits before creating a commit.",
              );
          }
          await this.permit(lease, "work.change.commit", {
            change_digest: input.changeDigest,
            message_digest: sha(input.message),
          });
          if (
            !pending &&
            (await this.snapshot(lease)).changeDigest !== snapshot.changeDigest
          )
            conflict();
          this.guard(lease);
          const commit =
            pending?.commit ??
            (await this.git(cwd, [
              "commit-tree",
              snapshot.tree,
              "-p",
              lease.head,
              "-m",
              input.message,
            ]));
          lease.pending = {
            action: "commit",
            key: input.operationKey,
            index: pending?.index ?? snapshot.index,
            before: input.expectedHead,
            commit,
            changeDigest: input.changeDigest,
          };
          this.save(lease);
          this.guard(lease);
          if (lease.head !== commit)
            await this.git(cwd, [
              "update-ref",
              "HEAD",
              commit,
              input.expectedHead,
            ]);
          lease.head = commit;
          const currentIndex = await this.git(cwd, ["write-tree"]);
          const committedTree = await this.git(cwd, [
            "rev-parse",
            `${commit}^{tree}`,
          ]);
          if (currentIndex !== committedTree) {
            if (currentIndex !== lease.pending.index)
              conflict(
                "An independent staged change must be reconciled before refreshing the index.",
              );
            this.guard(lease);
            await this.git(cwd, ["read-tree", commit]);
          }
          await this.snapshot(lease);
          delete lease.pending;
          return this.finish(lease, input.operationKey, this.view(lease));
        }
        case "attempts.integration-preview": {
          const { tree: _tree, ...preview } = await this.integration(
            lease,
            snapshot,
          );
          if (!editable || !member.integration) preview.allowedActions = [];
          return preview;
        }
        case "attempts.integrate": {
          if (!member.integration)
            conflict("Local integration is outside this approved plan.");
          return this.integrate(
            lease,
            snapshot,
            checkoutActions[action].parse(raw),
          );
        }
      }
    });
  }
}
