import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const commands = {
  automation: "automation-host",
  conversation: "conversation",
  delegation: "delegation",
  operations: "operation-management",
  supervision: "supervision",
  work: "work",
};
const [command, ...args] = process.argv.slice(2);
if (command === "--version") {
  const manifest = JSON.parse(
    await readFile(new URL("./runtime/package.json", import.meta.url), "utf8"),
  );
  console.log(`conductor ${manifest.version}`);
} else if (command && Object.hasOwn(commands, command)) {
  const module = new URL(
    `./runtime/packages/orchestration/${commands[command]}/dist/cli.js`,
    import.meta.url,
  );
  process.argv = [process.execPath, fileURLToPath(module), ...args];
  await import(module);
} else {
  console.log(
    `Usage: conductor <${Object.keys(commands).join("|")}> [arguments]`,
  );
  if (command && command !== "--help") process.exitCode = 2;
}
