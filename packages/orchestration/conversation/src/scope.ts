import { createHash } from "node:crypto";
import { realpath, stat } from "node:fs/promises";
import { isAbsolute, relative, sep } from "node:path";
import { id } from "./contracts.js";

export class ConversationError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "ConversationError";
  }
}

export async function openWorkspaceScope(
  path: string,
  authority = "standalone",
) {
  const workspace = await realpath(path);
  if (!(await stat(workspace)).isDirectory()) {
    throw new ConversationError(
      "workspace_scope",
      "The workspace must be a directory.",
    );
  }
  return { workspace, scope: JSON.stringify([id.parse(authority), workspace]) };
}

export function isWithin(root: string, path: string) {
  const child = relative(root, path);
  return child !== ".." && !child.startsWith(`..${sep}`) && !isAbsolute(child);
}

export function assertWithin(workspace: string, path: string) {
  if (!isWithin(workspace, path)) {
    throw new ConversationError(
      "workspace_scope",
      "The working directory is outside the authorized workspace.",
    );
  }
}

export async function resolveWorkspaceDirectory(
  workspace: string,
  cwd: string,
) {
  assertWithin(workspace, cwd);
  const directory = await realpath(cwd);
  assertWithin(workspace, directory);
  if (!(await stat(directory)).isDirectory()) {
    throw new ConversationError(
      "validation",
      "The working directory must be a directory.",
    );
  }
  return directory;
}

export function hash(value: unknown) {
  const canonical = JSON.stringify(value, (_key, item) =>
    item && typeof item === "object" && !Array.isArray(item)
      ? Object.fromEntries(
          Object.keys(item)
            .sort()
            .map((key) => [key, item[key]]),
        )
      : item,
  );
  return createHash("sha256").update(canonical).digest("hex");
}
