import { createConnection, Socket } from "node:net";
import { z } from "zod";

const loopbackDescriptor = z
  .string()
  .regex(/^loopback:[1-9][0-9]{0,4}:[a-f0-9]{64}$/)
  .refine((value) => Number(value.split(":")[1]) <= 65535);

export const suiteRelayDescriptor = z.union([
  z.coerce.number().int().min(3),
  loopbackDescriptor,
]);
export type SuiteRelayDescriptor = z.infer<typeof suiteRelayDescriptor>;

export function openSuiteRelay(descriptor: SuiteRelayDescriptor) {
  if (typeof descriptor === "number") {
    return new Socket({ fd: descriptor, readable: true, writable: true });
  }

  const [, port, capability] = loopbackDescriptor.parse(descriptor).split(":");
  const socket = createConnection({ host: "127.0.0.1", port: Number(port) });
  // The capability authorizes this one child to use its parent's relay.
  socket.write(`${capability}\n`);
  return socket;
}
