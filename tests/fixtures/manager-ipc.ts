import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { createServer, type Socket } from "node:net";
import { createInterface } from "node:readline";

// Exercise ManagerHost's native transport, including Windows endpoint rereads.
// A client can send the final proof and the request in the same TCP packet.
export function managerFixture({
  socket,
  onRequest,
}: {
  socket: string;
  onRequest(peer: Socket, frame: string): void;
}) {
  const key = process.platform === "win32" ? randomBytes(32) : undefined;
  const peers = new Set<Socket>();
  const server = createServer((peer) => {
    peers.add(peer);
    peer.once("close", () => peers.delete(peer));
    const lines = createInterface({ input: peer });
    const receive = () => lines.once("line", (line) => onRequest(peer, line));
    if (!key) {
      receive();
      return;
    }
    peer.setTimeout(10_000, () => peer.destroy());
    lines.once("line", (hello) => {
      try {
        const client = JSON.parse(hello).nonce;
        if (typeof client !== "string" || !/^[0-9a-f]{64}$/.test(client))
          return peer.destroy();
        const nonce = randomBytes(32).toString("hex");
        const proof = (role: "client" | "server") =>
          createHmac("sha256", key)
            .update(`aixand.local/2 ${role}\0${client}${nonce}`, "ascii")
            .digest("hex");
        peer.write(`${JSON.stringify({ nonce, proof: proof("server") })}\n`);
        lines.once("line", (answer) => {
          try {
            const response = JSON.parse(answer).proof;
            if (
              typeof response === "string" &&
              timingSafeEqual(
                Buffer.from(response),
                Buffer.from(proof("client")),
              )
            ) {
              receive();
              return;
            }
          } catch {
            // Malformed client proof.
          }
          peer.destroy();
        });
      } catch {
        peer.destroy();
      }
    });
  });

  return {
    async listen() {
      if (key) server.listen(0, "127.0.0.1");
      else server.listen(socket);
      await once(server, "listening");
      if (!key) return;
      const address = server.address();
      if (!address || typeof address === "string")
        throw new Error("Expected a manager loopback endpoint.");
      await writeFile(
        socket,
        JSON.stringify({
          schema: "aixand.local/2",
          port: address.port,
          token: key.toString("hex"),
        }),
        { flag: "wx", mode: 0o600 },
      );
    },
    async close() {
      if (!server.listening) return;
      const closed = once(server, "close");
      server.close();
      for (const peer of peers) peer.destroy();
      await closed;
    },
  };
}
