import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { AutomationError, type AutomationSource } from "@conductor/automation";
import { openPrivateDatabase, operationScope } from "@conductor/operations";
import { and, asc, eq, gt } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { z } from "zod";

export const webhookBodyLimit = 64 * 1024;
const signatureWindowSeconds = 300;
const channelName = z.string().regex(/^[a-z0-9][a-z0-9_-]{0,79}$/);
const keyHex = z.string().regex(/^[a-fA-F0-9]{64}$/);
const channelConfig = z.record(channelName, keyHex);
const envelope = z.strictObject({
  version: z.literal(1),
  id: z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,199}$/),
  type: z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$/),
  payload: z.json(),
});
type Envelope = z.output<typeof envelope>;

const deliveries = sqliteTable("webhook_deliveries", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  scope: text().notNull(),
  channel: text().notNull(),
  eventId: text("event_id").notNull(),
  bodyDigest: text("body_digest").notNull(),
  event: text({ mode: "json" }).notNull().$type<Envelope>(),
  receivedAt: integer("received_at").notNull(),
});

export class WebhookError extends Error {
  constructor(
    readonly status: 400 | 401 | 409 | 413,
    readonly code: string,
  ) {
    super(code);
  }
}

function parseEnvelope(body: Buffer): Envelope {
  try {
    const raw = JSON.parse(
      new TextDecoder("utf-8", { fatal: true }).decode(body),
    );
    const pending: { value: unknown; depth: number }[] = [
      { value: raw, depth: 0 },
    ];
    while (pending.length) {
      const entry = pending.pop();
      if (!entry?.value || typeof entry.value !== "object") continue;
      if (entry.depth > 24)
        throw new Error("Webhook payload is too deeply nested.");
      for (const value of Object.values(entry.value))
        pending.push({ value, depth: entry.depth + 1 });
    }
    return envelope.parse(raw);
  } catch {
    throw new WebhookError(400, "invalid_event");
  }
}

export class WebhookInbox {
  private readonly scope;
  private readonly keys;
  private readonly sqlite;
  private readonly db;
  private readonly now;

  constructor(options: {
    directory: string;
    scope: string;
    channels: Record<string, string>;
    now?: () => number;
  }) {
    this.scope = operationScope.parse(options.scope);
    this.keys = new Map(
      Object.entries(channelConfig.parse(options.channels)).map(
        ([name, hex]) => [name, Buffer.from(hex, "hex")],
      ),
    );
    if (!this.keys.size)
      throw new Error("Configure at least one webhook channel.");
    this.now = options.now ?? Date.now;
    this.sqlite = openPrivateDatabase(
      options.directory,
      "automation-webhooks.sqlite3",
    );
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite.exec(`
        CREATE TABLE IF NOT EXISTS webhook_deliveries (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT,
          scope TEXT NOT NULL, channel TEXT NOT NULL, event_id TEXT NOT NULL,
          body_digest TEXT NOT NULL, event TEXT NOT NULL, received_at INTEGER NOT NULL,
          UNIQUE (scope, channel, event_id)
        );
        CREATE INDEX IF NOT EXISTS webhook_deliveries_cursor
          ON webhook_deliveries(scope, channel, sequence);
      `);
      this.db = drizzle(this.sqlite);
    } catch (error) {
      this.sqlite.close();
      throw error;
    }
  }

  close() {
    this.sqlite.close();
  }

  accept(
    channel: string,
    timestamp: unknown,
    signature: unknown,
    body: Buffer,
  ) {
    if (body.length > webhookBodyLimit)
      throw new WebhookError(413, "body_too_large");
    const key = this.keys.get(channel);
    const now = this.now();
    if (
      !key ||
      typeof timestamp !== "string" ||
      !/^[1-9][0-9]{0,11}$/.test(timestamp) ||
      Math.abs(Math.floor(now / 1000) - Number(timestamp)) >
        signatureWindowSeconds ||
      typeof signature !== "string" ||
      !/^v1=[0-9a-f]{64}$/.test(signature)
    )
      throw new WebhookError(401, "invalid_signature");
    const expected = createHmac("sha256", key)
      .update(`conductor.webhook.v1\n${channel}\n${timestamp}\n`)
      .update(body)
      .digest();
    if (!timingSafeEqual(expected, Buffer.from(signature.slice(3), "hex")))
      throw new WebhookError(401, "invalid_signature");

    const event = parseEnvelope(body);
    const bodyDigest = createHash("sha256").update(body).digest("hex");
    return this.sqlite
      .transaction(() => {
        const retained = this.db
          .select()
          .from(deliveries)
          .where(
            and(
              eq(deliveries.scope, this.scope),
              eq(deliveries.channel, channel),
              eq(deliveries.eventId, event.id),
            ),
          )
          .get();
        if (retained) {
          if (retained.bodyDigest !== bodyDigest)
            throw new WebhookError(409, "event_id_conflict");
          return {
            eventId: event.id,
            receivedAt: retained.receivedAt,
            replayed: true,
          };
        }
        this.db
          .insert(deliveries)
          .values({
            scope: this.scope,
            channel,
            eventId: event.id,
            bodyDigest,
            event,
            receivedAt: now,
          })
          .run();
        return { eventId: event.id, receivedAt: now, replayed: false };
      })
      .immediate();
  }

  source(): AutomationSource {
    const route = `webhook:${createHash("sha256").update(this.scope).digest("hex")}`;
    const configured = (reference: string) => {
      if (!this.keys.has(reference))
        throw new AutomationError(
          "source_unavailable",
          "Unknown webhook channel.",
        );
    };
    return {
      validate: (source) => {
        configured(source.reference);
        if (
          source.input !== undefined ||
          (source.route && source.route !== route)
        )
          throw new AutomationError(
            "source_route",
            "Use the configured webhook channel.",
          );
        return { ...source, route };
      },
      observe: async ({ reference, route: recordedRoute }, checkpoint) => {
        configured(reference);
        if (recordedRoute !== route)
          throw new AutomationError(
            "source_route",
            "The webhook scope has changed.",
          );
        const after = checkpoint === null ? 0 : Number(checkpoint);
        if (!Number.isSafeInteger(after) || after < 0)
          throw new AutomationError(
            "source_cursor",
            "Invalid webhook checkpoint.",
          );
        const page = this.db
          .select({ sequence: deliveries.sequence, event: deliveries.event })
          .from(deliveries)
          .where(
            and(
              eq(deliveries.scope, this.scope),
              eq(deliveries.channel, reference),
              gt(deliveries.sequence, after),
            ),
          )
          .orderBy(asc(deliveries.sequence))
          .limit(8)
          .all();
        const last = page.at(-1);
        return {
          checkpoint: last ? String(last.sequence) : checkpoint,
          events: page.map(({ event }) => ({
            id: event.id,
            data: event,
            lineage: [],
          })),
        };
      },
    };
  }
}

export async function openLocalWebhookInbox(directory: string, scope: string) {
  const filename = process.env.CONDUCTOR_WEBHOOK_CHANNELS_FILE;
  if (!filename) return undefined;
  if (!isAbsolute(filename))
    throw new Error("Use an absolute CONDUCTOR_WEBHOOK_CHANNELS_FILE.");
  let channels: Record<string, string>;
  try {
    channels = channelConfig.parse(
      JSON.parse(await readFile(filename, "utf8")),
    );
  } catch {
    throw new Error("Unable to read the webhook channel configuration.");
  }
  return new WebhookInbox({ directory, scope, channels });
}
