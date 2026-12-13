import { execFile } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import { AuthoringProtocolError, WorkflowAuthoring } from "./client.js";

const run = promisify(execFile);

/** Use the authoring subcommand of a locally installed, frontend-enabled IR binary. */
export function localAuthoring(
  binaryPath: string,
  catalogPaths: readonly string[] = [],
): WorkflowAuthoring {
  const executable = resolve(binaryPath);
  const catalogs = catalogPaths.flatMap((path) => ["--catalog", resolve(path)]);
  return new WorkflowAuthoring(async (request) => {
    const directory = await mkdtemp(join(tmpdir(), "conductor-authoring-"));
    const path = join(directory, "request.json");
    try {
      await writeFile(path, JSON.stringify(request), { mode: 0o600 });
      const { stdout } = await run(executable, ["author", path, ...catalogs], {
        timeout: 30_000,
        maxBuffer: 8 * 1024 * 1024,
      });
      try {
        return JSON.parse(stdout) as unknown;
      } catch {
        throw new AuthoringProtocolError(
          "Local IR authoring returned invalid JSON",
        );
      }
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
}
