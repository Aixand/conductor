import { createHmac, randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import {
  AutomationService,
  type AutomationTarget,
} from "../packages/orchestration/automation/dist/index.js";
import { startWebhookServer } from "../packages/orchestration/automation-host/dist/webhook-server.js";
import {
  openLocalWebhookInbox,
  WebhookInbox,
} from "../packages/orchestration/automation-host/dist/webhooks.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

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
}, 15_000);

it.skipIf(!sentinelPython)(
  "rechecks the live webhook key after Sentinel dispatch authorization",
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "webhook-revocation-"));
    const filename = join(directory, "channels.json");
    const scope = "automation:revocable";
    const firstKey = randomBytes(32);
    const nextKey = randomBytes(32);
    const configure = (secret: Buffer) =>
      writeFile(
        filename,
        JSON.stringify({ releases: secret.toString("hex") }),
        { mode: 0o600 },
      );
    const cleanup: (() => void | Promise<void>)[] = [];
    vi.stubEnv("CONDUCTOR_WEBHOOK_CHANNELS_FILE", filename);
    try {
      await configure(firstKey);
      const listener = await openLocalWebhookInbox(directory, scope);
      const inbox = await openLocalWebhookInbox(directory, scope);
      if (!listener || !inbox)
        throw new Error("The webhook inbox is unavailable.");
      cleanup.push(
        () => listener.close(),
        () => inbox.close(),
      );
      const app = await startWebhookServer(listener, 0);
      cleanup.push(() => app.close());
      const origin = await app.getUrl();
      const post = (id: string, key: Buffer) => {
        const body = JSON.stringify({
          version: 1,
          id,
          type: "release",
          payload: null,
        });
        const timestamp = String(Math.floor(Date.now() / 1000));
        const signature = createHmac("sha256", key)
          .update(`conductor.webhook.v1\nreleases\n${timestamp}\n${body}`)
          .digest("hex");
        return fetch(`${origin}/v1/webhooks/releases`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-conductor-timestamp": timestamp,
            "x-conductor-signature": `v1=${signature}`,
          },
          body,
        });
      };
      const sentinel = await startSentinel(directory);
      cleanup.push(sentinel.close);
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const authorized = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      let pause = true;
      let now = 1_800_000_000_000;
      const receipts = new Map<string, { key: string }>();
      const admit = vi.fn<AutomationTarget["admit"]>(async ({ key }) => {
        receipts.set(key, { key });
        throw new Error("The acceptance reply was interrupted.");
      });
      const scheduler = new AutomationService({
        directory,
        scope,
        pollMs: 1,
        now: () => now,
        sources: { webhook: inbox.source() },
        targets: {
          fixture: {
            validate: (target) => ({ ...target, route: "fixture:owner" }),
            inspect: async ({ key }) => {
              const receipt = receipts.get(key);
              return receipt
                ? { state: "settled", receipt }
                : { state: "absent" };
            },
            admit,
          },
        },
        policy: {
          async authorize(operation) {
            const decision = await policy.authorize(operation);
            if (operation.operation === "automation.dispatch" && pause) {
              pause = false;
              authorized.resolve();
              await release.promise;
            }
            return decision;
          },
        },
      });
      cleanup.push(() => scheduler.close());
      const rule = await scheduler.createAuthorized({
        key: "release-handler",
        target: { kind: "fixture", reference: "approved" },
        event: { source: { kind: "webhook", reference: "releases" } },
      });
      expect((await post("revoked", firstKey)).status).toBe(202);
      const tick = scheduler.tick();
      try {
        await Promise.race([
          authorized.promise,
          tick.then(() => {
            throw new Error("Expected Sentinel to authorize before dispatch.");
          }),
        ]);
        await configure(nextKey);
        expect((await post("new-delivery", firstKey)).status).toBe(401);
        expect(await (await post("revoked", nextKey)).json()).toMatchObject({
          replayed: true,
        });
      } finally {
        release.resolve();
        await tick;
      }
      expect(admit).not.toHaveBeenCalled();
      expect(scheduler.inspect(rule.id)?.occurrences).toMatchObject([
        {
          event: { id: "revoked" },
          state: "skipped",
          detail: "event_source_revoked",
        },
      ]);
      expect((await post("new-delivery", nextKey)).status).toBe(202);
      now++;
      await scheduler.tick();
      expect(admit).toHaveBeenCalledTimes(1);
      expect(scheduler.inspect(rule.id)?.occurrences).toMatchObject([
        { event: { id: "revoked" }, state: "skipped" },
        { event: { id: "new-delivery" }, state: "uncertain" },
      ]);
      await writeFile(filename, "{}");
      now++;
      await scheduler.tick();
      expect(admit).toHaveBeenCalledTimes(1);
      expect(scheduler.inspect(rule.id)?.occurrences).toMatchObject([
        { event: { id: "revoked" }, state: "skipped" },
        {
          event: { id: "new-delivery" },
          state: "admitted",
          receipt: expect.any(Object),
        },
      ]);
    } finally {
      vi.unstubAllEnvs();
      for (const close of cleanup.reverse()) await close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  15_000,
);

it("keeps Suite channel authority private to the selected workspace and reloads it", async () => {
  const folder = await mkdtemp(join(tmpdir(), "suite-channels-"));
  vi.stubEnv("CONDUCTOR_WEBHOOK_CHANNELS_FILE", "");
  try {
    const scope = `suite-workspace:${"1".repeat(64)}`;
    const file = join(folder, `channels-${"1".repeat(64)}.json`);
    const inbox = await openLocalWebhookInbox(folder, scope);
    const other = await openLocalWebhookInbox(
      folder,
      `suite-workspace:${"2".repeat(64)}`,
    );
    const source = { kind: "webhook", reference: "deploy" };
    try {
      if (!inbox || !other)
        throw new Error("Suite channel registry unavailable");
      expect(() => inbox.source().validate(source)).toThrow();
      await writeFile(
        file,
        JSON.stringify({ deploy: randomBytes(32).toString("hex") }),
        { mode: 0o600 },
      );
      expect(inbox.source().validate(source).reference).toBe("deploy");
      expect(() => other.source().validate(source)).toThrow();
      await writeFile(file, "{}");
      expect(() => inbox.source().validate(source)).toThrow();
    } finally {
      inbox?.close();
      other?.close();
    }
  } finally {
    vi.unstubAllEnvs();
    await rm(folder, { recursive: true, force: true });
  }
});
