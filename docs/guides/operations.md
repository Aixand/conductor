# Unified operation management

Build Conductor and set `CONDUCTOR_STATE_DIR` to a private absolute directory. Set `CONDUCTOR_OPERATIONS_SCOPE` to the trusted workspace or application scope, then configure the owner routes you want that scope to read. The projection defaults to the state directory. Set `CONDUCTOR_OPERATIONS_VIEW_HOME` to store it in a separate private directory.

```sh
printf '%s\n' '{"kind":"workflow","limit":20}' | pnpm --silent operations list
printf '%s\n' '{"id":"<operation-id>","condition":"settled","timeoutMs":5000}' | pnpm --silent operations wait
printf '%s\n' '{"id":"<operation-id>","after":0}' | pnpm --silent operations events
```

Use a returned `op_` ID for common reads. Keep the owner-qualified references when using native tools or looking up related operations. `inspect` refreshes the view, `result` pages the exact owner response, and `controls` shows retained cancellation receipts. An acknowledged cancellation is tracked independently of observed settlement. When an event page reports a retention gap, refresh the operation and continue replay from `gap.resumeAfter`.

## Authorize reads

Set `CONDUCTOR_SENTINEL_OPERATION_ACCESS=1` and configure the host's Sentinel credential to govern the shared operation request handler. Grant `operations.list`, `operations.inspect`, `operations.result`, `operations.events`, `operations.follow`, `operations.owner_events`, `operations.wait`, `operations.controls`, and `operations.cancel` independently. A list or unfiltered event page binds to the request's scope and filters. An exact read binds to the scoped operation and owner route. For approval, use the command and operation ID as the key, such as `result:op_<id>`, or use `list:scope` for a list. Approval also binds to the exact page or filters.

With operation access enabled, grant a collection read on the scope's event binding and on each permitted source binding. Sentinel sees `context.data_classification` as `operation_index` for the collection and `operation_metadata` for each source. Use `context.operation_kind` and `context.owner_route_id` to restrict those sources. An explicit source denial removes the source before synchronization, link filtering, pagination and retention gap calculation. A pending review or outage stops the page. Aggregate pages omit diagnostic details, cancellation receipts, automation lineage and links to other routes.

Use an authorized list to import operations before selecting an ID. Exact reads classify the response as `operation_diagnostics`, `operation_result` or `owner_events`. Embedded callers use `readList`, `readEvents` and `readControlHistory` for protected pages. Synchronous projections are available only to hosts without an access policy. The CLI, MCP and automation event reader call these same service methods.

## Publish a reviewed workflow result

Use `pnpm --silent operations publish-result` on a trusted publisher host. Run the workflow with Conductor's Sentinel job budget enabled and let its budget owner report success. Use the same enforcing project and actor, `WORKFLOW_RUNNER_HOME`, `CONDUCTOR_WORKFLOW_STATE_DIR`, `CONDUCTOR_WORKFLOW_SCOPE` and `CONDUCTOR_WORKFLOW_ROUTE` for publication. Install the [Sentinel artifact policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#review-a-workflow-result-for-publication). Keep the publisher environment, private journal, Runner connection and destination under operator control.

Create an empty private directory owned by the publisher. Set `CONDUCTOR_WORKFLOW_ARTIFACT` in the host environment to a JSON object like this one.

```json
{"directory":"/private/releases","project":"sample-project","scope":"workspace:release","route":"runner","destination":"reports","fields":{"passed":"boolean","status":["ready","held"],"tests":"integer"}}
```

For [classified publication](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/workflow-artifact-classified.json), add the following member to the host configuration after checking the output. Replace all placeholders with the IDs and digest of that specific result. A label starts with a lowercase ASCII letter and can contain up to 64 lowercase letters, digits, underscores or hyphens in total.

```json
{"classification":{"label":"internal","jobId":"JOB-<UUID>","attemptId":"ATT-<UUID>","contentDigest":"<64 hex characters>"}}
```

Conductor rejects a class supplied on stdin. The job ID, attempt ID and digest must match the completed result before Sentinel reviews the class and destination. Keep the original configuration for deletion and receipt recovery. The existing publication command remains available without a classification when the project policy permits it.

Every output must be declared and every declared field must exist. Use 1–64 ASCII field names beginning with a letter. Values can be booleans, safe integers or members of an explicit list of up to 64 ASCII labels. Nested values, free text and extra fields fail the check. For an independent digest, sort the expected output keys, serialize compact JSON without a trailing newline and hash the UTF-8 bytes with SHA-256. Hash the sorted fields object the same way for the checks digest. The destination digest covers the compact JSON array of the directory's real path and `"workflow-artifacts.sqlite3"`.

Read the workflow journal reference and Runner's completed job from the trusted owner. Use the journal UUID, the Runner job and attempt IDs, and the independently computed lowercase digest. Send this request on stdin with the placeholders replaced.

```json
{"key":"build","operationId":"<journal UUID>","jobId":"JOB-<UUID>","attemptId":"ATT-<UUID>","contentDigest":"<64 hex characters>"}
```

The first eligible request returns `policy_approval_required`. After independent review, retry the same request with `CONDUCTOR_SENTINEL_APPROVAL_OPERATION=artifact:<journal UUID>` and `CONDUCTOR_SENTINEL_APPROVAL_ID` set to the returned approval ID. Conductor checks the source and destination again before committing. A successful response contains the receipt and `replayed`. The local SQLite table `workflow_artifacts` stores `operation_id`, `content` and `receipt` together. An authorized retry returns the original receipt. Conflicting content cannot replace the original row. Limit access to the directory to trusted consumers and use read-only connections for readers. This command does not upload artifacts or authorize arbitrary file exports.

## Remove a published workflow result

With the [deletion policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#review-removal-of-a-published-result) installed, use `pnpm --silent operations delete-result` on the original publishing host. Supply the same request and add `publicationDecisionId` and `publicationApprovalId` from the original receipt's `decisionId` and `approvalId`. Keep the Runner job, budget record and original release configuration available. After a separate independent review, retry with `CONDUCTOR_SENTINEL_APPROVAL_OPERATION=delete-artifact:<journal UUID>` and the new `CONDUCTOR_SENTINEL_APPROVAL_ID`.

Under a write lock, Conductor compares the stored bytes and publication receipt before removing the row. It retains a content-free receipt in `workflow_artifact_deletions` in the same transaction. Keep this record to prevent republication of that operation in this store. An authorized deletion retry retrieves the original removal receipt. The command removes the published copy only. Runner history, backups and previously delivered copies remain, and SQLite deletion does not guarantee physical erasure.

## Inspect and cancel a workflow continuation

Use the workflow journal and Runner route that registered the continuation. Set `CONDUCTOR_MCP_OPERATION_CONTROLS=1` to expose `cancel_operation` through orchestration MCP. For a bound registration, use the `op_` ID and current revision returned by `list_operations`. The entry has `owner.kind = runner_continuation`. Its `owner.id` names the journal registration, and `externalId` is Runner’s continuation ID.

```sh
printf '%s\n' '{"id":"<operation-id>","key":"cancel-follow-up","expectedRevision":2}' | pnpm --silent operations cancel
```

Replace the example revision with the observed revision. With all controls enabled, the request passes through `operations.cancel`, `workflow.cancel_continuation` and `runner.workflow.cancel_continuation`. The owner verifies the registration and parent. After approval or an interrupted response, retry with the same ID, key and original revision. A pending owner review returns `approvalId` beside the cancellation receipt. An acknowledged receipt confirms the control even if a subsequent status read is unavailable. If a child was already submitted, use its own authorized controls.

Runner capability `workflow_continuation_read` version 1 selects the single-registration read. Grant `runner.workflow.continuation` to refresh bound entries, even if history is already allowed. The resource is the continuation ID. The request includes `context.query.parent_job_id`, digests of both keys, Runner home and the exact response digest. A denied read never falls back to listing siblings. An older owner or an unbound registration requires a history lookup. The parent event page still needs its own permission.

Pending reads report `availability.approvalId` on the direct response. The shared projection and event feed omit this ID. After independent review, retry the original request. Workflow results require a live owner read, including after a prior success or upgrade. Previously stored copies are discarded on the next result request. For sources that allow offline results, a refused result read invalidates the cached copy.
