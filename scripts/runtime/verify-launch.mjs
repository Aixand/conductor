import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const [directory, target] = process.argv.slice(2);
const detected = {
  "darwin-arm64": "macos-arm64",
  "linux-x64": "linux-x86_64-gnu",
  "win32-x64": "windows-x86_64-msvc",
}[`${process.platform}-${process.arch}`];
assert.equal(detected, target, "Run the packaged test on its native target");

const runtime = resolve(directory);
assert.equal(
  existsSync(join(runtime, "runtime/node_modules/better-sqlite3/build")),
  false,
  "SQLite build metadata must stay out of the installed runtime",
);
const state = mkdtempSync(join(tmpdir(), "conductor-state-"));
try {
  const environment = Object.fromEntries(
    Object.entries(process.env).filter(
      ([name]) => !/^(CONDUCTOR_|NODE_PATH$|NODE_OPTIONS$)/i.test(name),
    ),
  );
  environment.CONDUCTOR_STATE_DIR = state;
  environment.CONDUCTOR_AUTOMATION_SCOPE = "native-package-fixture";
  const run = (...args) =>
    execFileSync(process.execPath, [join(runtime, "launch.mjs"), ...args], {
      cwd: state,
      env: environment,
      encoding: "utf8",
      input: "{}",
      timeout: 30_000,
    }).trim();
  const { version } = JSON.parse(
    readFileSync(join(runtime, "runtime", "package.json"), "utf8"),
  );
  assert.equal(run("--version"), `conductor ${version}`);
  for (const command of [
    "automation",
    "conversation",
    "delegation",
    "operations",
    "supervision",
    "work",
  ]) {
    assert.match(run(command, "--help"), /^Usage: /u, command);
  }
  assert.deepEqual(JSON.parse(run("automation", "check")), { ready: true });
  assert.deepEqual(JSON.parse(run("automation", "list")), []);
  console.log(JSON.stringify({ target, version, packagedRuntime: true }));
} finally {
  rmSync(state, { recursive: true, force: true });
}
