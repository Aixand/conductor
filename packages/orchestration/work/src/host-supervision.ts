import { z } from "zod";
import { type Binding, type Data, denied } from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";
import { supervisionActions } from "./supervision-commands.js";

export async function supervision(
  runtime: Runtime,
  binding: Binding,
  action: string,
  input: Data,
): Promise<Data> {
  if (
    runtime.owner.profile.mode !== "managed" ||
    !Object.hasOwn(supervisionActions, action)
  )
    denied();
  await runtime.check(binding);
  return z
    .record(z.string(), z.unknown())
    .parse(await runtime.coordinator(binding).execute(action, input));
}
