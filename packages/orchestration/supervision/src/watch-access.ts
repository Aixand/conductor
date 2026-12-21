import { hash } from "@conductor/conversation/scope";
import {
  authorizeScopedRead,
  type GovernedOperation,
  type OperationPolicy,
} from "@conductor/operations/sentinel";
import { validateReplayLimit, type Watch } from "./contracts.js";

// Never put owner identifiers, routes or message contents in policy history.
export function watchSelection(target: Watch) {
  validateReplayLimit(target);
  const fields: Record<string, string | number | boolean> = {};
  for (const [key, value] of Object.entries(target)) {
    if (value === undefined) continue;
    fields[key] =
      key === "kind" ||
      key === "mode" ||
      typeof value === "boolean" ||
      typeof value === "number"
        ? value
        : hash(value);
  }
  return fields;
}

export type WatchAuthority = {
  monitor_id: string;
  revision: number;
  proof: NonNullable<GovernedOperation["parameters"]>;
};

export function authorizeWatch(
  policy: OperationPolicy,
  scope: string,
  monitorKey: string,
  target: Watch,
  phase: "register" | "observe" | "resolved_turn" | "verify",
  origin?: Watch,
  authority?: WatchAuthority,
) {
  const selection = watchSelection(target);
  return authorizeScopedRead(
    policy,
    {
      operation: "supervision.watch",
      scope,
      route: scope,
      target: hash(selection),
    },
    {
      ...(authority && {
        monitor_id: authority.monitor_id,
        revision: authority.revision,
      }),
      watch: selection,
      phase,
      monitor_key_digest: hash(monitorKey),
      ...(origin && { source_watch_digest: hash(watchSelection(origin)) }),
    },
    authority?.proof,
  );
}
