import { canonicalDigest } from "@conductor/operations";
import { z } from "zod";
import { eventPage } from "./host-journal.js";
import { type Binding, conflict, type Data } from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";

const request = z.strictObject({
  limit: z.int().min(1).max(100).default(50),
  cursor: z.string().max(4096).optional(),
});
export async function projectEvents(
  runtime: Runtime,
  binding: Binding,
  input: Data,
) {
  const { owner, auth, journal } = runtime;
  const query = request.parse(input);
  const scope = auth.authority(binding);
  const feed = journal.feed(scope);
  const key = (name: string, value?: string) =>
    `events.${canonicalDigest([scope, name, value, feed.generation])}`;
  await owner.preflight(binding, "events.poll");
  await auth.permit(binding, "events.poll", query);
  if (!feed.subscription) {
    const opened = await owner.call(binding, "events.open", {}, key("open"));
    feed.subscription = z.uuid().parse(opened.subscriptionId);
    journal.subscription(scope, feed.generation, feed.subscription);
  }
  const subscriptionId = feed.subscription;
  async function acknowledge(acknowledgement: string) {
    await owner.call(
      binding,
      "events.ack",
      { subscriptionId, acknowledgement },
      key("ack", acknowledgement),
    );
    journal.acknowledge(scope, feed.generation, acknowledgement);
  }
  if (feed.pending) await acknowledge(feed.pending);
  const batch = eventPage.parse(
    await owner.call(binding, "events.poll", { subscriptionId, limit: 100 }),
  );
  if (batch.reset) {
    await owner.call(
      binding,
      "events.reset",
      {
        subscriptionId,
        reason:
          "Rebuild the authorized Suite projection after an event stream gap.",
      },
      key("reset"),
    );
    journal.reset(scope, feed.generation);
    // Reset before scanning. Changes during a rebuild are delivered by the next poll.
    let cursor: string | undefined;
    const seen = new Set<string>();
    do {
      const page = await owner.call(binding, "items.query", {
        cursor,
        limit: 100,
      });
      await auth.permit(binding, "items.query", { cursor, limit: 100 }, page, {
        purpose: "rebuild",
      });
      cursor = z.string().nullish().parse(page.nextCursor) ?? undefined;
      if (cursor && seen.has(cursor)) conflict();
      if (cursor) seen.add(cursor);
    } while (cursor);
    return { ...journal.page(scope, undefined, query.limit), reset: true };
  }
  journal.project(scope, feed.generation, batch.items, batch);
  if (batch.acknowledgement) await acknowledge(batch.acknowledgement);
  if (owner.profile.mode === "managed") {
    const prior = journal.db
      .prepare(
        "SELECT max(CAST(eventId AS INTEGER)) AS last FROM projection WHERE authority=? AND generation=? AND source='conductor'",
      )
      .get(scope, feed.generation) as { last: number | null };
    const events = runtime
      .coordinator(binding)
      .eventPage(prior.last ?? 0).items;
    if (events.length) {
      await auth.authorize(binding, "work.plan.inspect", {
        surface: "events",
        page_digest: canonicalDigest(events),
      });
      journal.project(
        scope,
        feed.generation,
        events.map((e) => ({
          eventId: String(e.sequence),
          source: "conductor",
          type: "run.changed",
        })),
      );
    }
  }
  const result = journal.page(scope, query.cursor, query.limit);
  await auth.permit(binding, "events.poll", query, result);
  return result;
}
