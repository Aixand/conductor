# Cross-scope workflow access

## Inspect one workflow admission across scopes

The local `inspect-cross-scope` command requires an active Sentinel grant for one workflow operation. Have the source project operator issue it through `POST /v1/workflow-disclosure-grants`. Use `reference.operationId` from the workflow submission receipt, the source workflow scope, and the retained Runner route. Configure `CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT` with the returned grant ID and the matching fields. Replace any previous local grant label with the issued UUID.

```json
{
  "grantId": "00000000-0000-4000-8000-000000000002",
  "reader": {"scope":"workspace:reader","project":"reader-project","actor":"reviewer"},
  "source": {"scope":"workspace:source","project":"source-project","actor":"metadata-discloser"},
  "sourceDirectory": "/absolute/private/source-workflow-state",
  "operationId": "00000000-0000-4000-8000-000000000001",
  "route": "runner:source",
  "view": "workflow_admission_metadata"
}
```

Set `CONDUCTOR_OPERATIONS_SCOPE` and the standard Sentinel configuration to the reader identity. Set `CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_TOKEN` to the separate source project's client credential for the grant's source actor. Both authorizations use the configured Sentinel origin. The reader policy evaluates `operations.cross_scope_request`. The source policy evaluates `operations.cross_scope_inspect` with the source scope, exact route, classification `retained_workflow_admission_metadata`, and retained `context.source_revision`. After review, retry the same request while the revision matches. Sentinel recovers each exact review.

```sh
printf '%s\n' '{"operationId":"00000000-0000-4000-8000-000000000001","sourceScope":"workspace:source","route":"runner:source","view":"workflow_admission_metadata"}' |
  pnpm --silent operations inspect-cross-scope
```

The view returns the retained admission revision, whether a Runner job is bound, and whether cancellation was requested. Before returning it, Conductor asks Sentinel to confirm both decisions against the current grant, credentials, policies, and reviews, then rereads the retained revision. To revoke access, the source project operator sends an empty JSON object to `POST /v1/workflow-disclosure-grants/<grant-id>/revoke`.

## List or export granted workflow admissions

Have the source project operator issue a collection grant with `access` set to `list` or `export` and `operation_ids` set to the exact workflow UUIDs, up to 50. In `CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT`, use the returned `grantId` and replace `operationId` with the matching `operationIds` array and `access` value. Use the same reader and source credential settings as for an exact inspection.

```sh
printf '%s\n' '{"sourceScope":"workspace:source","route":"runner:source","view":"workflow_admission_metadata","limit":10}' |
  pnpm --silent operations list-cross-scope
```

For another page, send the previous response's `nextCursor` object as `after`. A null cursor marks the final page. Rows are ordered by operation UUID. The page's `total` and cursor are computed from the grant's IDs that match the retained source scope, Runner route, and workflow kind. The CLI checks both authorities and the current page on every request.

For export, run `export-cross-scope` with an export grant and send `sourceScope`, `route`, and `view`. The export returns all matching admission metadata with a `snapshotSha256` over the rest of the response serialized with sorted object keys and no whitespace. Workflow inputs, results, and other payloads have separate read policies.

Configure `operations.cross_scope_list_request` and `operations.cross_scope_export_request` in the reader project, and `operations.cross_scope_list` and `operations.cross_scope_export` in the source project. Each decision uses the grant UUID as its resource ID. An approval authorizes the original list parameters or export snapshot. A changed source snapshot requires fresh source review.

## Read granted workflow inputs or results across scopes

Have a source project operator issue a grant for the workflow UUID, the retained Runner job ID, and Runner's Sentinel actor. Pass these as `operation_id`, `owner_job_id`, and `owner_actor` to Sentinel. Set `access` to `inputs` or `result`. Runner must use the grant's source project, Conductor scope, and owner route with `RUNNER_SENTINEL_WORKFLOW_ACCESS=1`.

Use the exact-inspection grant configuration with the issued `grantId`, the matching `access`, and `sourceRunnerEndpoint` set by the host to the absolute private Runner IPC endpoint. Set `view` to `workflow_inputs` or `workflow_result` in both the grant configuration and the request. Invoke `inputs-cross-scope` or `result-cross-scope` with `operationId`, `sourceScope`, `route`, and `view`.

The reader project governs `operations.cross_scope_inputs_request` and `operations.cross_scope_result_request`. The source project governs `operations.cross_scope_inputs` and `operations.cross_scope_result`. Runner applies its `runner.workflow.inspect` or `runner.workflow.result` policy to the exact job, grant, and payload digest. Retrying the same request recovers the reviewed Runner and source decisions. Sentinel revalidates all three decisions together before Conductor emits the payload. The result view includes the run state and result. The input view includes the original submitted inputs.

## Use cross-scope workflow grants from MCP

Set `CONDUCTOR_MCP_GROUPS=operations` on the standalone orchestration MCP with the same grant and credentials as the CLI. The server advertises one cross-scope workflow tool for that grant.

| Grant access | MCP tool |
| --- | --- |
| Inspect one admission | `inspect_cross_scope_workflow_admission` |
| List admissions | `list_cross_scope_workflow_admissions` |
| Export admissions | `export_cross_scope_workflow_admissions` |
| Read workflow inputs | `read_cross_scope_workflow_inputs` |
| Read workflow result | `read_cross_scope_workflow_result` |

Use the corresponding CLI request fields as tool arguments. A pending response includes `approvalId` for the appropriate operator to review in Sentinel. Retry the same arguments after review. An MCP reconnect or a switch between CLI and MCP can recover that review while the grant, snapshot, and policy still match. Embedded standalone hosts can use the same commands through `executeLocalOperationRequest`.
