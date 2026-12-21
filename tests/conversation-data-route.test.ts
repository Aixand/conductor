import { execFile } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { test } from "vitest";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

test.skipIf(!sentinelPython)(
  "checks classified Suite destinations again at handoff and preserves receipt replay",
  async () => {
    const root = await mkdtemp(join(tmpdir(), "data-route-"));
    try {
      const host = await startSentinel(root);
      try {
        const env = { ...process.env };
        for (const key of Object.keys(env))
          if (key.startsWith("CONDUCTOR_")) delete env[key];
        await promisify(execFile)(
          process.execPath,
          [
            fileURLToPath(
              new URL(
                "./fixtures/conversation-data-route.mjs",
                import.meta.url,
              ),
            ),
            root,
          ],
          {
            env: {
              ...env,
              CONDUCTOR_SENTINEL_URL: host.url,
              CONDUCTOR_SENTINEL_TOKEN: host.client,
            },
            timeout: process.platform === "win32" ? 60_000 : 15_000,
          },
        );
      } finally {
        await host.close();
      }
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 75_000 : 20_000,
);
