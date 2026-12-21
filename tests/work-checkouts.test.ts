import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { CheckoutOwner } from "../packages/orchestration/work/dist/checkouts.js";
import type {
  CoordinatorOptions,
  MemberExecution,
} from "../packages/orchestration/work/dist/plan-contracts.js";

// These Windows tests launch dozens of separate Git processes. Budget the
// harness independently of the unchanged per-command and test profile limits.
const windows = process.platform === "win32";
if (windows) vi.setConfig({ testTimeout: 60_000 });
const integrationTimeout = windows
  ? 180_000
  : process.platform === "darwin"
    ? 60_000
    : undefined;

const cleanups: (() => unknown)[] = [];
afterEach(async () => {
  for (const f of cleanups.reverse()) await f();
  cleanups.length = 0;
});
async function checkout(budget?: CoordinatorOptions["budget"]) {
  const root = await mkdtemp(join(tmpdir(), "work-git-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  const repo = join(root, "repo"),
    directory = join(root, "state");
  await mkdir(directory, { mode: 0o700 });
  await mkdir(join(repo, "src"), { recursive: true });
  const git = (...args: string[]) =>
    execFileSync(
      "git",
      [
        "-C",
        repo,
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@localhost",
        "-c",
        "commit.gpgsign=false",
        ...args,
      ],
      { encoding: "utf8" },
    ).trim();
  git("init", "-b", "main");
  await writeFile(join(repo, "src", "unit"), "original");
  git("add", "src");
  git("commit", "-m", "fixture");
  git("branch", "delivery");
  const bindingRevision = 1,
    repositoryId = randomUUID();
  const owner = new CheckoutOwner({
    directory,
    binding: { bindingRevision, repositoryId },
    budget,
    repository: {
      repositoryId,
      directory: repo,
      targetRef: "refs/heads/delivery",
      runtimeIsolation: true,
      profiles: {
        unit: {
          executable: process.execPath,
          args: ["-e", "process.exit(0)"],
          timeoutMs: 5000,
          costMicros: budget ? 420 : undefined,
        },
      },
    },
    authorize: async () => randomUUID(),
    isActive: () => true,
  } as unknown as CoordinatorOptions);
  cleanups.push(() => owner.close());
  const pin = await owner.pin(),
    read = { runId: randomUUID(), attemptId: randomUUID() };
  const member = {
    ...pin,
    allowedPaths: ["src"],
    testProfiles: ["unit"],
    generation: 1,
    requestKey: randomUUID(),
    workItemId: randomUUID(),
    attemptId: read.attemptId,
    ownerSettled: true,
    state: "review",
    integration: true,
  } as MemberExecution;
  const lease = await owner.prepare(
    read.runId,
    member,
    pin.baseCommit,
    budget
      ? {
          lane: "test",
          runId: read.runId,
          runPlanId: randomUUID(),
          planDigest: "1".repeat(64),
          requestKey: member.requestKey,
          targetId: "dev",
          workItemId: member.workItemId,
          generation: 1,
          limits: {
            maxItems: 2,
            maxMinutes: 10,
            maxRetries: 0,
            concurrency: 1,
            stopOnFailure: false,
          },
        }
      : undefined,
  );
  member.checkout = lease.checkout;
  const write = (expectedHead = pin.baseCommit) => ({
    ...read,
    operationKey: randomUUID(),
    expectedHead,
    bindingRevision,
    leaseId: lease.checkout.leaseId,
    generation: 1,
  });
  const call = (
    name: Parameters<typeof owner.execute>[0],
    input: unknown = read,
    guard?: () => void,
  ) => owner.execute(name, input, member, guard);
  return {
    call,
    owner,
    member,
    read,
    write,
    pin,
    repo,
    git,
    workspace: lease.directory,
  };
}
it(
  "preserves local files and verifies exact commits before updating a separate enrolled ref",
  async () => {
    const { call, member, read, write, pin, repo, git, workspace } =
      await checkout();
    const {
      items: [file],
    } = (await call("attempts.files")) as {
      items: { fileId: string; digest: string }[];
    };
    const save = {
      ...write(),
      fileId: file.fileId,
      expectedDigest: file.digest,
      content: "edited",
    };
    await call("attempts.save", save);
    await expect(
      call("attempts.save", { ...save, ...write(), content: "lost update" }),
    ).rejects.toThrow();
    expect(await readFile(join(workspace, "src", "unit"), "utf8")).toBe(
      "edited",
    );
    const { changeDigest } = (await call("attempts.changes")) as {
      changeDigest: string;
    };
    const { head } = (await call("attempts.commit", {
      ...write(),
      changeDigest,
      message: "unit change",
    })) as { head: string };
    expect(head).not.toBe(pin.baseCommit);
    expect(await call("attempts.integration-preview")).toMatchObject({
      conflicts: ["checks_required"],
    });
    await call("attempts.test", { ...write(head), profileId: "unit" });
    const preview = (await call("attempts.integration-preview", read)) as {
      targetHead: string;
      changeDigest: string;
    };
    const input = {
      ...write(head),
      targetHead: preview.targetHead,
      changeDigest: preview.changeDigest,
    };
    await expect(
      call("attempts.integrate", { ...input, targetHead: head }),
    ).rejects.toThrow();
    await expect(call("attempts.integrate", input)).rejects.toThrow(
      /different checkout action/,
    );
    expect(git("rev-parse", "delivery")).toBe(preview.targetHead);
    const corrected = { ...input, operationKey: randomUUID() };
    const receipt = (await call("attempts.integrate", corrected)) as {
      integratedCommit: string;
    };
    expect(await call("attempts.integrate", corrected)).toEqual(receipt);
    expect(git("rev-parse", "delivery")).toBe(receipt.integratedCommit);
    expect(git("rev-parse", "HEAD")).toBe(pin.baseCommit);
    expect(await readFile(join(repo, "src", "unit"), "utf8")).toBe("original");
    member.state = "completed";
    member.targetKind = "agent";
    const cleanup = { ...write(head), reason: "accepted" };
    await expect(call("attempts.cleanup", cleanup)).rejects.toThrow(
      /original checkout delegation/,
    );
    expect(await readFile(join(workspace, "src", "unit"), "utf8")).toBe(
      "edited",
    );
    member.targetKind = "workflow";
    const workflowCleanup = { ...write(head), reason: "accepted" };
    const released = await call("attempts.cleanup", workflowCleanup);
    expect(released).toMatchObject({ state: "released" });
    expect(await call("attempts.cleanup", workflowCleanup)).toEqual(released);
  },
  integrationTimeout,
);
it("rejects stale leases, arbitrary test commands, concurrent edits and unapproved paths", async () => {
  const { workspace, member, call, write } = await checkout();
  await expect(
    call("attempts.test", { ...write(), generation: 2, profileId: "unit" }),
  ).rejects.toThrow();
  await expect(
    call("attempts.test", { ...write(), profileId: "unit", args: ["custom"] }),
  ).rejects.toThrow();
  member.ownerSettled = false;
  await expect(
    call("attempts.test", { ...write(), profileId: "unit" }),
  ).rejects.toThrow();
  await writeFile(join(workspace, "other"), "unrelated");
  await expect(call("attempts.changes")).rejects.toThrow(/outside/);
});
it("does not repeat a test when metering settlement loses its reply", async () => {
  const steps: string[] = [],
    receiptId = randomUUID();
  const budget: NonNullable<CoordinatorOptions["budget"]> = async (
    action,
    input,
  ) => {
    steps.push(action);
    expect(input).toMatchObject({
      lane: "test",
      testProfileId: "unit",
      forecastMicros: 420,
    });
    if (action === "settle") {
      expect(input.test).toMatchObject({ profileId: "unit", costMicros: 420 });
      if (steps.length === 3) throw Error("lost settlement");
    }
    return { receiptId };
  };
  const { write, call } = await checkout(budget);
  const command = { ...write(), profileId: "unit" };
  await expect(call("attempts.test", command)).rejects.toThrow(
    /lost settlement/,
  );
  expect(await call("attempts.test", command)).toMatchObject({
    budgetState: "settled",
    budgetReceipt: receiptId,
  });
  expect(steps).toEqual(["reserve", "check", "settle", "settle"]);
});
it("does not overwrite an unrelated staged version when committing a dirty checkout", async () => {
  const { workspace, write, call } = await checkout();
  await writeFile(join(workspace, "src", "unit"), "staged");
  execFileSync("git", ["-C", workspace, "add", "src/unit"]);
  await writeFile(join(workspace, "src", "unit"), "unstaged");
  const { changeDigest } = (await call("attempts.changes")) as {
    changeDigest: string;
  };
  await expect(
    call("attempts.commit", { ...write(), changeDigest, message: "unsafe" }),
  ).rejects.toThrow(/overlapping/);
  expect(
    execFileSync("git", ["-C", workspace, "show", ":src/unit"], {
      encoding: "utf8",
    }),
  ).toBe("staged");
});
it(
  "recovers the same immutable edit, commit and merge after a lost coordinator reply",
  async () => {
    const { call, write, workspace, git, member } = await checkout();
    const {
      items: [file],
    } = (await call("attempts.files")) as {
      items: { fileId: string; digest: string }[];
    };
    const edit = {
      ...write(),
      expectedDigest: file.digest,
      fileId: file.fileId,
      content: "saved",
    };
    const saved = await call("attempts.save", edit);
    const { changeDigest } = (await call("attempts.changes")) as {
      changeDigest: string;
    };
    const commit = { ...write(), changeDigest, message: "Review approved" };
    const receipt = (await call("attempts.commit", commit)) as { head: string };
    expect(await call("attempts.commit", commit)).toEqual(receipt);
    await expect(
      call("attempts.commit", { ...commit, message: "Different payload" }),
    ).rejects.toThrow();
    await call("attempts.test", { ...write(receipt.head), profileId: "unit" });
    const preview = (await call("attempts.integration-preview")) as {
      targetHead: string;
      changeDigest: string;
    };
    const merge = {
      ...write(receipt.head),
      targetHead: preview.targetHead,
      changeDigest: preview.changeDigest,
    };
    const integrated = await call("attempts.integrate", merge);
    expect(await call("attempts.integrate", merge)).toEqual(integrated);
    expect(git("rev-list", "--count", "delivery")).toEqual("3");
    await writeFile(join(workspace, "src", "unit"), "newer change");
    expect(await call("attempts.save", edit)).toEqual(saved);
    expect(await readFile(join(workspace, "src", "unit"), "utf8")).toEqual(
      "newer change",
    );
    member.state = "completed";
    await expect(
      call("attempts.cleanup", { ...write(receipt.head), reason: "Review" }),
    ).rejects.toThrow();
  },
  integrationTimeout,
);

it("blocks a retired attempt and releases an unstarted test when authority is paused during admission", async () => {
  const calls: string[] = [];
  const receiptId = randomUUID();
  let paused = false;
  const { call, member, write } = await checkout(async (action) => {
    calls.push(action);
    if (action === "check") paused = true;
    return { receiptId };
  });
  await expect(
    call("attempts.test", { ...write(), profileId: "unit" }, () => {
      if (paused) throw Error("paused");
    }),
  ).rejects.toThrow(/paused/);
  expect(calls).toEqual(["reserve", "check", "release"]);
  expect(await call("attempts.test-receipts")).toMatchObject({
    items: [{ state: "not_started", budgetState: "released" }],
  });
  member.state = "failed";
  await expect(
    call("attempts.test", { ...write(), profileId: "unit" }),
  ).rejects.toThrow();
  expect(calls).toHaveLength(3);
});

it("serves a file read arriving during the coordinator's evidence refresh", async () => {
  const { call, owner, member } = await checkout();
  const [evidence, files] = await Promise.all([
    owner.evidence(member),
    call("attempts.files"),
  ]);
  expect(evidence?.checkout.leaseId).toEqual(member.checkout?.leaseId);
  expect(files).toMatchObject({ items: [{ path: "src/unit" }] });
});

it("rechecks authority after a background checkout read releases its lock", async () => {
  const { call, owner, member, write } = await checkout();
  let paused = false;
  const reading = owner.evidence(member);
  const command = call(
    "attempts.test",
    { ...write(), profileId: "unit" },
    () => {
      if (paused) throw Error("paused during refresh");
    },
  );
  paused = true;
  await expect(command).rejects.toThrow(/paused during refresh/);
  await reading;
  expect(await call("attempts.test-receipts")).toMatchObject({ items: [] });
});
