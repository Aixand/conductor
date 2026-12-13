import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { openPrivateDatabase } from "../packages/core/operations/dist/index.js";
import { AutomationScheduler } from "../packages/orchestration/automation/dist/index.js";

it("preserves timer history and work references when enabling scheduler events", async () => {
  const directory = await mkdtemp(join(tmpdir(), "schedule-upgrade-"));
  const db = openPrivateDatabase(directory, "legacy.sqlite3");
  try {
    db.pragma("foreign_keys = ON");
    db.exec(`
      CREATE TABLE automation_schedules (
        id TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL, target TEXT NOT NULL,
        revision INTEGER NOT NULL, enabled INTEGER NOT NULL, first_due INTEGER NOT NULL,
        interval_ms INTEGER, next_due INTEGER
      );
      CREATE TABLE automation_occurrences (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, scope TEXT NOT NULL,
        schedule_id TEXT NOT NULL REFERENCES automation_schedules(id), revision INTEGER NOT NULL,
        due_at INTEGER NOT NULL, observed_at INTEGER NOT NULL, target TEXT NOT NULL,
        state TEXT NOT NULL, receipt TEXT, UNIQUE(schedule_id, due_at)
      );
      CREATE TABLE work_dispatch_runs (occurrence_id TEXT NOT NULL REFERENCES automation_occurrences(id));
      INSERT INTO automation_schedules VALUES
        ('old', 'work:legacy', '{"kind":"work","reference":"approved"}', 1, 1, 1000, NULL, NULL);
      INSERT INTO automation_occurrences VALUES
        (7, 'timer-1', 'work:legacy', 'old', 1, 1000, 1000, '{"kind":"work","reference":"approved"}', 'pending', NULL),
        (8, 'timer-2', 'work:legacy', 'old', 1, 1100, 1100, '{"kind":"work","reference":"approved"}', 'admitted', '{"prior":true}');
      INSERT INTO work_dispatch_runs VALUES ('timer-2');
    `);
    const scheduler = new AutomationScheduler(db, "work:legacy", () => 1000);
    const event = scheduler.enqueueEvent("old", "work-manager:a");
    expect(event).toMatchObject({
      sequence: 9,
      dueAt: 1000,
      eventKey: "work-manager:a",
    });
    expect(scheduler.enqueueEvent("old", "work-manager:a")).toEqual(event);
    expect(scheduler.enqueueEvent("old", "work-manager:b")?.id).not.toBe(
      event?.id,
    );
    expect(scheduler.pendingEvent("old")).toEqual(event);
    expect(scheduler.take("old")).toMatchObject({
      id: "timer-1",
      eventKey: null,
    });
    expect(scheduler.history("old", 7)[0]).toMatchObject({
      id: "timer-2",
      receipt: { prior: true },
    });
    expect(
      db.prepare("SELECT occurrence_id FROM work_dispatch_runs").pluck().get(),
    ).toBe("timer-2");
    expect(db.pragma("foreign_key_check")).toEqual([]);
    expect(db.pragma("foreign_keys", { simple: true })).toBe(1);
    scheduler.cancel("old");
    expect(scheduler.pendingEvent("old")).toBeNull();
    expect(scheduler.enqueueEvent("old", "work-manager:c")).toBeNull();
  } finally {
    db.close();
    await rm(directory, { recursive: true, force: true });
  }
});
