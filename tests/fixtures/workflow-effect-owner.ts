import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { type AddressInfo, createServer as createSocket } from "node:net";
import { join } from "node:path";

export const holdWorkflowReply = Symbol("hold workflow reply until disconnect");

export function workflowStopReceipt(
  op: string,
  args: { job_id: string; step_id?: string },
) {
  return op === "cancel"
    ? { cancelled: true, job_id: args.job_id, step_id: args.step_id }
    : {};
}

export async function workflowEffectOwner(
  path: string,
  respond: (request: { op: string; args: { job_id: string } }) => unknown,
  registerCleanup: (cleanup: () => Promise<void>) => void,
  runnerStopped?: () => boolean,
) {
  const token =
    process.platform === "win32" ? randomBytes(32).toString("hex") : undefined;
  const owner = createSocket((connection) => {
    if (runnerStopped) {
      connection.on("error", (error: NodeJS.ErrnoException) => {
        // An intentionally killed Runner may reset an in-flight status read.
        if (error.code !== "ECONNRESET" || !runnerStopped()) throw error;
      });
    }
    let buffer = "";
    let authenticated = token === undefined;
    connection.setEncoding("utf8");
    connection.on("data", (chunk) => {
      buffer += chunk;
      if (!authenticated) {
        const end = buffer.indexOf("\n");
        if (end < 0 && buffer.length <= 256) return;
        try {
          authenticated =
            end >= 0 &&
            end <= 256 &&
            JSON.parse(buffer.slice(0, end)).token === token;
        } catch {
          authenticated = false;
        }
        if (!authenticated) {
          connection.destroy();
          return;
        }
        buffer = buffer.slice(end + 1);
      }
      if (!buffer.endsWith("\n")) return;
      const reply = respond(JSON.parse(buffer));
      if (reply === holdWorkflowReply) return;
      if (reply === null) connection.end();
      else connection.end(`${JSON.stringify(reply)}\n`);
    });
  });
  const listening = once(owner, "listening");
  if (token) owner.listen(0, "127.0.0.1");
  else owner.listen(path);
  await listening;
  registerCleanup(async () => {
    const closed = once(owner, "close");
    owner.close();
    await closed;
  });
  if (token) {
    const { port } = owner.address() as AddressInfo;
    await writeFile(path, "", { flag: "wx" });
    const script = `
$ErrorActionPreference = 'Stop'
$path = [Console]::ReadLine()
$owner = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$acl = [Security.AccessControl.FileSecurity]::new()
$acl.SetSecurityDescriptorSddlForm("O:$($owner)D:P(A;;FA;;;$($owner))")
Set-Acl -LiteralPath $path -AclObject $acl
`;
    execFileSync(
      join(
        process.env.SystemRoot ?? "",
        "System32",
        "WindowsPowerShell",
        "v1.0",
        "powershell.exe",
      ),
      [
        "-NoLogo",
        "-NoProfile",
        "-NonInteractive",
        "-EncodedCommand",
        Buffer.from(script, "utf16le").toString("base64"),
      ],
      { input: `${path}\n`, windowsHide: true, timeout: 10_000 },
    );
    await writeFile(
      path,
      JSON.stringify({ schema: "aixand.local/1", port, token }),
    );
  }
}
