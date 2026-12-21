import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { join } from "node:path";
import { promisify } from "node:util";

const text = "private-instructions";
export const renderDigest = `sha256:${createHash("sha256")
  .update(JSON.stringify(`[user]\n${text}\n`))
  .digest("hex")}`;

export async function runtimeInstructions(python: string, root: string) {
  const store = join(root, "runtime-prompts");
  const { stdout } = await promisify(execFile)(python, [
    "-c",
    'import sys; from prompt_manager import Manager; print(Manager(home=sys.argv[1]).create_managed("review", content=sys.argv[2])["revision"])',
    store,
    text,
  ]);
  return {
    store,
    revision: stdout.trim(),
    publisher: "local",
    package: "review",
    prompt: "review",
    required: true,
  } as const;
}
