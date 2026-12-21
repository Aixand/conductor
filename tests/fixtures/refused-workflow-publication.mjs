import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { setTimeout } from "node:timers/promises";
import { pathToFileURL } from "node:url";

const fixture = JSON.parse(readFileSync(0, "utf8"));
const entry = pathToFileURL(
  join(fixture.conductor, "packages/orchestration/workflows/dist/index.js"),
);
const resolve = createRequire(entry);
const load = (name) => import(pathToFileURL(resolve.resolve(name)).href);
const { WorkflowControl } = await import(entry);
const { OperationJournal } = await load("@conductor/operations");
const { SentinelPolicy } = await load("@conductor/operations/sentinel");
const { localRunnerTransport, RunnerTransportError } =
  await load("@conductor/runner");
const { openLocalWorkflowDefinitions } = await load(
  "@conductor/workflow-definitions/local",
);

const scope = `suite:refused-publication:${fixture.caseId}`;
const journalDirectory = join(fixture.root, `journal-${fixture.caseId}`);
const definitions = openLocalWorkflowDefinitions({
  scope,
  directory: join(fixture.root, `definitions-${fixture.caseId}`),
  irCliPath: fixture.ir,
});
const journals = [];
const request = localRunnerTransport(fixture.socket, 5_000);
const connect = (route = request) => {
  const journal = new OperationJournal(journalDirectory);
  journals.push(journal);
  return new WorkflowControl({
    scope,
    journal,
    definitions,
    route: { id: "runner", request: route },
    policy: new SentinelPolicy({
      url: fixture.url,
      token: fixture.client,
      project: "fixture-project",
      actor: "fixture-actor",
    }),
  });
};

async function waitFor(observe) {
  for (let i = 0; i < 150; i++) {
    const value = await observe();
    if (value) return value;
    await setTimeout(100);
  }
  assert.fail("Timed out waiting for the workflow observation");
}

async function review(approval, resolution) {
  const response = await fetch(
    `${fixture.url}/v1/approvals/${approval}/review`,
    {
      method: "POST",
      headers: {
        authorization: `Bearer ${fixture.operator}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ resolution }),
    },
  );
  assert.equal(response.status, 200, await response.text());
}

try {
  const { reference } = await definitions.publish({
    definitionId: "restore-protected-publication",
    source: JSON.stringify({
      ir_version: "0.1",
      name: "Compensation",
      inputs: { target: { type: { kind: "string" } } },
      body: { kind: "sequence", steps: [] },
      outputs: {},
    }),
  });
  const control = connect();
  const original = await control.submit({
    key: "compensation-source",
    workflow: fixture.workflow,
  });
  const pending = await waitFor(async () => {
    const page = await control.events("compensation-source");
    return page.events.find(
      (event) => event.kind === "policy_approval_required",
    )?.data;
  });
  const active = (await control.lookup("compensation-source")).job;
  const source = {
    key: "compensation-source",
    attemptId: active.attempt_id,
    invocationId: fixture.invocation,
  };
  assert.equal(pending.invocation_id, source.invocationId);
  await assert.rejects(control.refusedPublication(source), {
    code: "failed_effect_unavailable",
  });
  await review(pending.approval_id, "rejected");
  await waitFor(
    async () =>
      (await control.result(source.key)).state === fixture.originalState,
  );
  const refusal = await control.refusedPublication(source);
  assert.equal(
    (await control.result(source.key)).error.code,
    fixture.originalError,
  );
  assert.equal(refusal.job_id, original.job.id);
  assert.equal(refusal.operation, "carrier.human.deliver");
  assert.equal(refusal.publication_id, `${original.job.id}:delivery`);
  assert.ok(!JSON.stringify(refusal).includes("Private workflow output"));
  for (const view of [
    await control.lookup(source.key),
    await control.result(source.key),
    await control.events(source.key),
  ]) {
    assert.ok(!JSON.stringify(view).includes(refusal.publication_digest));
  }
  await assert.rejects(
    control.refusedPublication({
      ...source,
      invocationId: "another-invocation",
    }),
    { code: "policy_denied" },
  );
  await assert.rejects(
    control.refusedPublication({ ...source, attemptId: "another-attempt" }),
    { code: "failed_effect_unavailable" },
  );
  const compensation = {
    key: "reviewed-compensation",
    reference,
    inputs: { target: "reviewed-publication" },
    reason: "Restore the previously reviewed workflow state",
    source: {
      ...source,
      publicationId: refusal.publication_id,
      publicationDigest: refusal.publication_digest,
      decisionId: refusal.decision_id,
    },
  };
  await assert.rejects(
    control.compensatePublication({
      ...compensation,
      key: "substituted-publication",
      source: {
        ...compensation.source,
        publicationDigest: `sha256:${"0".repeat(64)}`,
      },
    }),
    { code: "failed_effect_unavailable" },
  );
  const pendingCompensation = await control
    .compensatePublication(compensation)
    .catch((error) => error);
  assert.equal(
    pendingCompensation.code,
    "policy_approval_required",
    pendingCompensation.message,
  );
  assert.notEqual(
    pendingCompensation.decision.approval_id,
    pending.approval_id,
  );
  await review(pendingCompensation.decision.approval_id, "approved");
  let dropped = false;
  const lossy = connect(async (message) => {
    if (dropped)
      throw new RunnerTransportError(
        "Fixture connection is unavailable",
        "runner_connection",
      );
    const reply = await request(message);
    if (message.op === "submit") {
      dropped = true;
      throw new RunnerTransportError(
        "Fixture dropped the compensation receipt",
        "runner_connection",
      );
    }
    return reply;
  });
  const retry = structuredClone(compensation);
  const response = lossy.compensatePublication(retry);
  retry.inputs.target = "changed-during-recovery";
  await assert.rejects(response, {
    code: "runner_connection",
  });
  const reopened = connect();
  const accepted = await reopened.compensatePublication(compensation);
  assert.equal(accepted.replayed, true);
  assert.deepEqual(accepted.job.submission.inputs, compensation.inputs);
  assert.equal(
    accepted.job.submission.metadata["conductor.compensation"].source
      .decision_id,
    refusal.decision_id,
  );
  await waitFor(
    async () =>
      (await reopened.result(accepted.reference.key)).state === "completed",
  );
} finally {
  for (const journal of journals) journal.close();
  definitions.close();
}
