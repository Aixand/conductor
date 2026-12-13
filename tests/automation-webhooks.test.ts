import { createHmac, randomBytes } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import {
  AutomationService,
  type AutomationTarget,
} from "../packages/orchestration/automation/dist/index.js";
import { startWebhookServer } from "../packages/orchestration/automation-host/dist/webhook-server.js";
import { WebhookInbox } from "../packages/orchestration/automation-host/dist/webhooks.js";

it("authenticates webhook deliveries and recovers accepted events through scheduler restart", async () => {
  const directory = await mkdtemp(join(tmpdir(), "automation-webhooks-"));
  const key = randomBytes(32);
  const otherKey = randomBytes(32);
  const scope = "automation:project";
  let now = 1_800_000_000_000;
  const openInbox = (authority = scope) =>
    new WebhookInbox({
      directory,
      scope: authority,
      channels: {
        releases: key.toString("hex"),
        issues: otherKey.toString("hex"),
      },
      now: () => now,
    });
  const event = {
    version: 1,
    id: "release-7",
    type: "release.completed",
    payload: { status: "ready" },
  };
  const body = JSON.stringify(event);
  const cleanup: (() => void | Promise<void>)[] = [];
  let inbox = openInbox();
  cleanup.push(() => inbox.close());
  try {
    const listen = async () => {
      const app = await startWebhookServer(inbox, 0);
      cleanup.push(() => app.close());
      const origin = await app.getUrl();
      return (
        options: {
          channel?: string;
          content?: string;
          signedContent?: string;
          signedAt?: number;
          secret?: Buffer;
        } = {},
      ) => {
        const channel = options.channel ?? "releases";
        const content = options.content ?? body;
        const timestamp = String(options.signedAt ?? Math.floor(now / 1000));
        const digest = createHmac("sha256", options.secret ?? key)
          .update(`conductor.webhook.v1\n${channel}\n${timestamp}\n`)
          .update(options.signedContent ?? content)
          .digest("hex");
        return fetch(`${origin}/v1/webhooks/${channel}`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-conductor-timestamp": timestamp,
            "x-conductor-signature": `v1=${digest}`,
          },
          body: content,
        });
      };
    };
    const deliver = await listen();
    expect((await deliver({ channel: "unknown" })).status).toBe(401);
    expect((await deliver({ channel: "issues" })).status).toBe(401);
    expect((await deliver({ signedContent: `${body} ` })).status).toBe(401);
    expect((await deliver({ signedAt: now / 1000 - 301 })).status).toBe(401);
    expect((await deliver({ signedAt: now / 1000 + 301 })).status).toBe(401);
    expect((await deliver({ content: "{" })).status).toBe(400);
    expect(
      (await deliver({ content: JSON.stringify({ ...event, version: 2 }) }))
        .status,
    ).toBe(400);
    expect((await deliver({ content: " ".repeat(65_537) })).status).toBe(413);
    expect(
      (await deliver({ channel: "issues", secret: otherKey })).status,
    ).toBe(202);

    const deliveries = await Promise.all([deliver(), deliver()]);
    const acceptedAt = now;
    for (const delivery of deliveries) expect(delivery.status).toBe(202);
    const receipts = await Promise.all(
      deliveries.map((response) => response.json()),
    );
    expect(receipts).toEqual(
      expect.arrayContaining([
        { eventId: event.id, receivedAt: acceptedAt, replayed: false },
        { eventId: event.id, receivedAt: acceptedAt, replayed: true },
      ]),
    );
    expect(
      (
        await deliver({
          content: JSON.stringify({ ...event, type: "release.changed" }),
        })
      ).status,
    ).toBe(409);

    await cleanup.pop()?.();
    await cleanup.pop()?.();
    inbox = openInbox();
    cleanup.push(() => inbox.close());
    const restartDelivery = await listen();
    now += 301_000;
    const replay = await restartDelivery();
    expect(replay.status).toBe(202);
    expect(await replay.json()).toEqual({
      eventId: event.id,
      receivedAt: acceptedAt,
      replayed: true,
    });

    const target: AutomationTarget = {
      validate: (spec) => ({ ...spec, route: "fixture:owner" }),
      inspect: async () => ({ state: "absent" }),
      admit: vi.fn(async ({ key }) => ({ state: "settled", receipt: { key } })),
    };
    const startScheduler = (inbox: WebhookInbox, authority = scope) => {
      const service = new AutomationService({
        directory,
        scope: authority,
        targets: { fixture: target },
        sources: { webhook: inbox.source() },
        now: () => now,
        pollMs: 1,
      });
      cleanup.push(() => service.close());
      return service;
    };
    const scheduler = startScheduler(inbox);
    const definition = {
      key: "on-release",
      target: { kind: "fixture", reference: "allowed" },
      event: {
        source: { kind: "webhook", reference: "releases" },
        where: [
          {
            op: "equals" as const,
            path: ["payload", "status"],
            value: "ready",
          },
        ],
      },
    };
    expect(() =>
      scheduler.create({
        ...definition,
        event: { source: { kind: "webhook", reference: "unknown" } },
      }),
    ).toThrow(/unknown webhook channel/i);
    const { id } = scheduler.create(definition);
    const outsiderInbox = openInbox("automation:other-project");
    cleanup.push(() => outsiderInbox.close());
    const outside = startScheduler(outsiderInbox, "automation:other-project");
    const other = outside.create(definition);
    expect(await outside.tick()).toBe(0);
    expect(outside.inspect(other.id)?.occurrences).toEqual([]);
    expect(await scheduler.tick()).toBe(1);
    expect(scheduler.inspect(id)?.occurrences).toMatchObject([
      { state: "admitted", event: { id: event.id, data: event } },
    ]);

    const restored = startScheduler(inbox);
    now++;
    expect(await restored.tick()).toBe(0);
    expect(restored.inspect(id)?.occurrences).toHaveLength(1);
    expect(target.admit).toHaveBeenCalledTimes(1);
  } finally {
    for (const close of cleanup.reverse()) await close();
    await rm(directory, { recursive: true, force: true });
  }
});
