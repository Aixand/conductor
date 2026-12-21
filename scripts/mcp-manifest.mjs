import { createHash } from "node:crypto";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";

const entry = new Map([
  ["conversation", "index"],
  ["workflow", "workflows"],
  ["orchestration", "orchestration"],
]).get(process.argv[2]);

if (!entry) {
  console.error(
    "Usage: node scripts/mcp-manifest.mjs <conversation|workflow|orchestration>",
  );
  process.exitCode = 1;
} else {
  const client = new Client({ name: "conductor-manifest", version: "1.0.0" });
  try {
    await client.connect(
      new StdioClientTransport({
        command: process.execPath,
        args: [
          fileURLToPath(
            new URL(`../packages/mcps/dist/${entry}.js`, import.meta.url),
          ),
        ],
        env: process.env,
      }),
    );
    const tools = [];
    const visited = new Set();
    let cursor;
    do {
      const page = await client.listTools({ cursor });
      tools.push(...page.tools);
      cursor = page.nextCursor;
      if (cursor) {
        if (visited.has(cursor) || visited.size >= 100)
          throw new Error("Tool discovery did not return a bounded manifest.");
        visited.add(cursor);
      }
    } while (cursor);
    tools.sort((first, second) => first.name.localeCompare(second.name, "en"));
    const manifest = {
      schema: "conductor.mcp-tool-manifest/v1",
      entry: process.argv[2],
      protocolVersion: client.getNegotiatedProtocolVersion(),
      server: client.getServerVersion(),
      tools,
    };
    const canonical = JSON.stringify(manifest, (_key, value) =>
      value !== null && typeof value === "object" && !Array.isArray(value)
        ? Object.fromEntries(
            Object.keys(value)
              .sort()
              .map((key) => [key, value[key]]),
          )
        : value,
    );
    console.log(
      JSON.stringify(
        {
          ...manifest,
          digest: createHash("sha256").update(canonical).digest("hex"),
        },
        null,
        2,
      ),
    );
  } finally {
    await client.close();
  }
}
