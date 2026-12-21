import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { test } from "vitest";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

test.for(["deterministic", "Suite"])(
  "checks classified delegation before delivery to the %s owner",
  { timeout: 45000 },
  async (kind, context) => {
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    if (!sentinelPython || (kind === "Suite" && (!python || !suite)))
      return context.skip();
    const root = await mkdtemp(join(tmpdir(), "dr-"));
    try {
      const host = await startSentinel(root);
      let stop: (() => Promise<void>) | undefined;
      try {
        let descriptor = "";
        let workspace = root;
        if (kind === "Suite" && python && suite) {
          const child = spawn(
            python,
            [
              "-B",
              fileURLToPath(
                new URL("./fixtures/manager-host.py", import.meta.url),
              ),
              suite,
              "--delegation",
            ],
            { stdio: ["pipe", "pipe", "inherit"] },
          );
          const exited = once(child, "close");
          const lines = createInterface({ input: child.stdout });
          stop = async () => {
            lines.close();
            child.stdin.end();
            await exited;
          };
          const first = await lines[Symbol.asyncIterator]().next();
          if (first.done)
            throw new Error("The Suite delegation owner did not start.");
          ({ descriptor, workspace } = JSON.parse(first.value));
        }
        await promisify(execFile)(
          process.execPath,
          [
            fileURLToPath(
              new URL("./fixtures/delegation-data-route.mjs", import.meta.url),
            ),
            root,
          ],
          {
            env: {
              ...process.env,
              CONDUCTOR_WORKSPACE: workspace,
              CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
              CONDUCTOR_SENTINEL_URL: host.url,
              CONDUCTOR_SENTINEL_TOKEN: host.client,
              CONDUCTOR_SENTINEL_OPERATOR: host.operator,
            },
            timeout: 30000,
          },
        );
      } finally {
        try {
          await stop?.();
        } finally {
          await host.close();
        }
      }
    } finally {
      await rm(root, { recursive: true, force: true, maxRetries: 5 });
    }
  },
);
