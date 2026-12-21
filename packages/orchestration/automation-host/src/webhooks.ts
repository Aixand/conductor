import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { lstatSync, readFileSync } from "node:fs";
import { isAbsolute, join } from "node:path";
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
type Channels = z.output<typeof channelConfig>;

const deliveries = sqliteTable("webhook_deliveries", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  scope: text().notNull(),
  channel: text().notNull(),
  eventId: text("event_id").notNull(),
  bodyDigest: text("body_digest").notNull(),
  credentialId: text("credential_id"),
  event: text({ mode: "json" }).notNull().$type<Envelope>(),
  receivedAt: integer("received_at").notNull(),
});

export class WebhookError extends Error {
  constructor(
    readonly status: 400 | 401 | 409 | 413 | 503,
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
  private readonly channels;
  private readonly sqlite;
  private readonly db;
  private readonly now;

  constructor(options: {
    directory: string;
    scope: string;
    channels: Channels | (() => Channels);
    now?: () => number;
  }) {
    this.scope = operationScope.parse(options.scope);
    const channels = options.channels;
    this.channels = () => {
      try {
        return channelConfig.parse(
          typeof channels === "function" ? channels() : channels,
        );
      } catch {
        throw new AutomationError(
          "source_unavailable",
          "Unable to read the webhook channel configuration.",
        );
      }
    };
    this.channels();
    this.now = options.now ?? Date.now;
    this.sqlite = openPrivateDatabase(
      options.directory,
      "automation-webhooks.sqlite3",
    );
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite
        .transaction(() => {
          this.sqlite.exec(`
        CREATE TABLE IF NOT EXISTS webhook_deliveries (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT,
          scope TEXT NOT NULL, channel TEXT NOT NULL, event_id TEXT NOT NULL,
          body_digest TEXT NOT NULL, credential_id TEXT, event TEXT NOT NULL, received_at INTEGER NOT NULL,
          UNIQUE (scope, channel, event_id)
        );
        CREATE INDEX IF NOT EXISTS webhook_deliveries_cursor
          ON webhook_deliveries(scope, channel, sequence);
      `);
          const columns = this.sqlite.pragma(
            "table_info('webhook_deliveries')",
          ) as { name: string }[];
          if (!columns.some(({ name }) => name === "credential_id"))
            this.sqlite.exec(
              "ALTER TABLE webhook_deliveries ADD COLUMN credential_id TEXT",
            );
        })
        .immediate();
      this.db = drizzle(this.sqlite);
    } catch (error) {
      this.sqlite.close();
      throw error;
    }
  }

  close() {
    this.sqlite.close();
  }

  private key(channel: string) {
    const channels = this.channels();
    const key = Object.hasOwn(channels, channel)
      ? channels[channel]
      : undefined;
    return key ? Buffer.from(key, "hex") : undefined;
  }

  private credential(channel: string, key: Buffer) {
    return createHmac("sha256", key)
      .update(
        JSON.stringify([
          "conductor.webhook.credential.v1",
          this.scope,
          channel,
        ]),
      )
      .digest("hex");
  }

  accept(
    channel: string,
    timestamp: unknown,
    signature: unknown,
    body: Buffer,
  ) {
    if (body.length > webhookBodyLimit)
      throw new WebhookError(413, "body_too_large");
    let key: Buffer | undefined;
    try {
      key = this.key(channel);
    } catch {
      throw new WebhookError(503, "webhook_configuration_unavailable");
    }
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
            credentialId: this.credential(channel, key),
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
      if (!this.key(reference))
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
      dispatchAllowed: ({ reference, route: recordedRoute }, eventId) => {
        if (recordedRoute !== route) return false;
        const key = this.key(reference);
        if (!key) return false;
        const delivery = this.db
          .select({ credentialId: deliveries.credentialId })
          .from(deliveries)
          .where(
            and(
              eq(deliveries.scope, this.scope),
              eq(deliveries.channel, reference),
              eq(deliveries.eventId, eventId),
            ),
          )
          .get();
        return delivery?.credentialId === this.credential(reference, key);
      },
    };
  }
}

export async function openLocalWebhookInbox(directory: string, scope: string) {
  const filename = process.env.CONDUCTOR_WEBHOOK_CHANNELS_FILE;
  if (!filename) {
    const suite = /^suite-workspace:([a-f0-9]{64})$/.exec(scope);
    if (!suite) return undefined;
    // This scope has its own channel file in the private scheduler directory.
    // Re-read for each admission and dispatch so key changes take effect immediately.
    const file = join(directory, `channels-${suite[1]}.json`);
    return new WebhookInbox({
      directory,
      scope,
      channels: () => {
        try {
          const stat = lstatSync(file);
          if (
            !stat.isFile() ||
            stat.size > 32768 ||
            (process.platform !== "win32" &&
              (stat.uid !== process.getuid?.() || stat.mode & 0o077))
          )
            throw new Error("Check private channel file permissions.");
          return JSON.parse(readFileSync(file, "utf8"));
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code === "ENOENT") return {};
          throw error;
        }
      },
    });
  }
  if (!isAbsolute(filename))
    throw new Error("Use an absolute CONDUCTOR_WEBHOOK_CHANNELS_FILE.");
  return new WebhookInbox({
    directory,
    scope,
    channels: () => JSON.parse(readFileSync(filename, "utf8")),
  });
}
