import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const fixture = JSON.parse(readFileSync(0, "utf8"));
const entry = pathToFileURL(
  join(fixture.conductor, "packages/orchestration/delegation/dist/index.js"),
);
const resolve = createRequire(entry);
const { ManagerHost } = await import(
  pathToFileURL(resolve.resolve("@conductor/manager-suite")).href
);
const { SentinelPolicy } = await import(
  pathToFileURL(resolve.resolve("@conductor/operations/sentinel")).href
);
const { DelegationService } = await import(entry);
const owner = await ManagerHost.connect(fixture.descriptor, 10_000);
const control = await DelegationService.open({
  owner,
  workspace: fixture.workspace,
  stateDirectory: join(fixture.workspace, "conductor-report-journal"),
  accessPolicy: new SentinelPolicy({
    url: fixture.url,
    token: fixture.token,
    project: "report-project",
    actor: "conductor-actor",
  }),
});

try {
  if (!fixture.assignmentId) {
    const assignment = await control.assign({
      operationId: fixture.operationId ?? "report-refusal",
      provider: "codex",
      environmentId: "fixture-env",
      cwd: ".",
      objective: "Report the assigned outcome",
    });
    assert.equal(assignment.status, "completed");
    process.stdout.write(JSON.stringify(assignment));
  } else if (fixture.acknowledgment) {
    const { messageId, approvalId, decisionId, acknowledged } =
      fixture.acknowledgment;
    const assignment = await control.inspect(fixture.assignmentId);
    assert.equal(assignment.reportAccepted, true);
    assert.equal(assignment.carrierMessageId, messageId);
    assert.equal(assignment.reportAcknowledged, acknowledged);
    const review = { status: "required", approvalId, decisionId };
    assert.deepEqual(
      assignment.reportAcknowledgmentReview,
      acknowledged ? undefined : review,
    );
    const page = await control.events({ assignmentId: fixture.assignmentId });
    assert.deepEqual(
      page.events.map((event) => event.type),
      ["task.result.accepted", "task.result.acknowledgment_review"],
    );
    assert.deepEqual(page.events[1], {
      type: "task.result.acknowledgment_review",
      attemptId: fixture.attemptId,
      carrierMessageId: messageId,
      sequence: page.nextAfter,
      review,
    });
    process.stdout.write(JSON.stringify(assignment));
  } else {
    const assignment = await control.inspect(fixture.assignmentId);
    assert.equal(assignment.reportAccepted, false);
    assert.equal(assignment.carrierMessageId, null);
    assert.deepEqual(assignment.reportRefusal, {
      attemptId: fixture.attemptId,
      decisionId: fixture.decisionId,
    });
    const page = await control.events({ assignmentId: fixture.assignmentId });
    assert.deepEqual(page.events, [
      {
        type: "task.result.refused",
        attemptId: fixture.attemptId,
        decisionId: fixture.decisionId,
        sequence: page.nextAfter,
      },
    ]);
    process.stdout.write(JSON.stringify(assignment));
  }
} finally {
  control.close();
}
