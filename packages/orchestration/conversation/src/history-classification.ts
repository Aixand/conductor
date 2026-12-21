import { createHash } from "node:crypto";
import { readFile, realpath, stat } from "node:fs/promises";
import { isAbsolute, relative } from "node:path";
import { z } from "zod";
import { ConversationError } from "./index.js";
import { hash } from "./scope.js";

const identity = z.string().min(1).max(256);
const classification = z.string().regex(/^[a-z][a-z0-9_-]{0,63}$/u);
// Legacy rows describe only direct OpenCode transfers, even where another
// provider has the same environment and profile names.
const provider = z
  .enum(["opencode", "codex", "claude", "copilot"])
  .default("opencode");
const runtime = z
  .enum(["direct", "undercurrent", "codex-live"])
  .default("direct");
const configuration = z
  .strictObject({
    workspace: z.string().refine(isAbsolute),
    sources: z
      .array(
        z.strictObject({ provider, environmentId: identity, classification }),
      )
      .max(1_000),
    destinations: z
      .array(
        z.strictObject({
          provider,
          runtime,
          environmentId: identity,
          profile: identity,
          classifications: z.array(classification).max(100),
        }),
      )
      .max(1_000),
  })
  .refine(
    ({ sources, destinations }) =>
      new Set(
        sources.map(({ provider, environmentId }) =>
          JSON.stringify([provider, environmentId]),
        ),
      ).size === sources.length &&
      new Set(
        destinations.map(({ provider, runtime, environmentId, profile }) =>
          JSON.stringify([provider, runtime, environmentId, profile]),
        ),
      ).size === destinations.length,
  );

export async function historyClassification(
  file: string,
  workspace: string,
  transfer: {
    provider: string;
    runtime: string;
    historyMode?: string;
    sourceEnvironmentId: string;
    environmentId: string;
    profile: string;
  },
) {
  if (!isAbsolute(file))
    throw new ConversationError(
      "configuration",
      "Use an absolute native history classification file.",
    );
  let settings: z.infer<typeof configuration>;
  let configuredWorkspace: string;
  let fileDigest: string;
  try {
    if (!(await stat(file)).isFile())
      throw new Error("Expected a regular configuration file.");
    const bytes = await readFile(file);
    fileDigest = createHash("sha256").update(bytes).digest("hex");
    settings = configuration.parse(
      JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)),
    );
    configuredWorkspace = await realpath(settings.workspace);
  } catch {
    throw new ConversationError(
      "configuration",
      "Could not read the native history classification policy.",
    );
  }
  if (relative(workspace, configuredWorkspace) !== "")
    throw new ConversationError(
      "data_classification_denied",
      "The history classification policy belongs to a different workspace.",
    );
  const source = settings.sources.find(
    ({ environmentId, provider }) =>
      provider === transfer.provider &&
      environmentId === transfer.sourceEnvironmentId,
  );
  const destination = settings.destinations.find(
    ({ environmentId, profile, provider, runtime }) =>
      provider === transfer.provider &&
      runtime === transfer.runtime &&
      environmentId === transfer.environmentId &&
      profile === transfer.profile,
  );
  if (
    (transfer.historyMode === undefined
      ? transfer.provider !== "opencode" || transfer.runtime !== "direct"
      : !(
          (transfer.provider === "codex" &&
            transfer.historyMode === "codex-linux-history") ||
          (transfer.provider === "claude" &&
            transfer.historyMode === "claude-transcript-path") ||
          (transfer.provider === "copilot" &&
            transfer.historyMode === "copilot-session-link")
        )) ||
    !source ||
    !destination?.classifications.includes(source.classification)
  )
    throw new ConversationError(
      "data_classification_denied",
      transfer.provider === "opencode"
        ? "The source classification does not authorize this exact OpenCode destination."
        : "The source classification does not authorize this exact native history destination.",
    );
  return {
    fileDigest,
    context: {
      data_classification: source.classification,
      data_classification_source: "workspace_config",
      data_classification_digest: hash([
        workspace,
        transfer.provider,
        transfer.runtime,
        source,
        destination.environmentId,
        destination.profile,
        [...new Set(destination.classifications)].sort(),
      ]),
    },
  };
}
