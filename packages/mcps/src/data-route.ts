import { readFileSync, statSync } from "node:fs";
import { isAbsolute } from "node:path";
import { canonicalDigest } from "@conductor/operations";
import { z } from "zod";

const label = z.string().regex(/^[a-z][a-z0-9_-]{0,63}$/u);
const route = z.strictObject({
  project: z.string(),
  actor: z.string(),
  server: z.string(),
  provider: label,
  runtime: label,
  destination: label,
  tools: z.record(z.string().regex(/^[a-z][a-z0-9_]{0,127}$/u), label),
});

export class DataRouteChanged extends Error {}

function read(file: string) {
  try {
    const info = statSync(file);
    if (isAbsolute(file) && info.isFile() && info.size <= 65536)
      return route.parse(JSON.parse(readFileSync(file, "utf8")));
  } catch {
    // Do not include paths or file contents in MCP errors.
  }
  throw new DataRouteChanged("The MCP data route is unavailable.");
}

// A trusted launcher dedicates this stdio connection to one recipient.
export class DataRoute {
  private readonly config: z.infer<typeof route>;
  private readonly digest: string;

  constructor(
    private readonly file: string,
    server: string,
    selected: Set<string>,
  ) {
    const config = read(file);
    if (
      config.server !== server ||
      config.project !== process.env.CONDUCTOR_SENTINEL_PROJECT ||
      config.actor !== process.env.CONDUCTOR_SENTINEL_ACTOR ||
      Object.keys(config.tools).length !== selected.size ||
      [...selected].some((name) => !Object.hasOwn(config.tools, name))
    )
      throw new Error(
        "The MCP data route must cover this actor, project, server and exact tool selection.",
      );
    this.config = config;
    this.digest = canonicalDigest(config);
  }

  check() {
    if (canonicalDigest(read(this.file)) !== this.digest)
      throw new DataRouteChanged("The MCP data route changed.");
  }

  facts(name: string) {
    const { provider, runtime, destination, tools } = this.config;
    const classification = tools[name];
    if (!classification) throw new DataRouteChanged("Unclassified MCP tool.");
    return {
      classification,
      provider,
      runtime,
      destination,
      digest: this.digest,
    };
  }
}
