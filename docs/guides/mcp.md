# Connect MCP clients

Choose the stdio server that owns the tools your client needs. Build the
[workspace](../getting-started/installation.md) first and set the environment
on the process that launches the server.

## Agent-facing orchestration MCPs

Use `pnpm --silent conversation:mcp` for the configured Manager or Connect conversation route. Standalone terminal and delegation tools appear when the local Manager host advertises those capabilities. Use `pnpm --silent workflow:mcp` for the configured Runner route and exact workflow definitions. Both entries provide scoped operation listing and bounded waits.

Run `pnpm --silent orchestration:mcp` with the comma-separated `CONDUCTOR_MCP_GROUPS` granted to that connection. Set the same owner configuration as the corresponding CLI.

| Group | Host settings |
| --- | --- |
| `authoring` | Set `CONDUCTOR_IR_CLI` to the absolute IR executable. When Sentinel is enabled, set `CONDUCTOR_WORKFLOW_SCOPE` and grant [draft preparation](../../packages/workflow/authoring/README.md#orchestration-mcp-permissions). Set the workflow definitions home and scope to add revision lookup. Set `CONDUCTOR_MCP_PUBLISH_DEFINITIONS=1` for a trusted publisher or `CONDUCTOR_MCP_RETIRE_DEFINITIONS=1` for a trusted retirement operator. |
| `supervision` | Set the state directory, workspace, and local Manager descriptor. This group performs operator monitor controls. |
| `evaluation` | Use this group in a dedicated connection. The trusted host supplies `CONDUCTOR_MCP_EVALUATION_CONTEXT` with the assigned `monitorId`, `conversationId`, `turnId`, and `authority`. The token stays in host configuration. |
| `work` | Set the Work Manager Python, database, workspace, actor, and Work scope along with the execution owner settings. |
| `automation` | Set the state directory, automation scope, and configured source and target routes. Start the scheduler worker to dispatch occurrences. |
| `operations` | Set `CONDUCTOR_STATE_DIR`, `CONDUCTOR_OPERATIONS_SCOPE`, and the authorized owner routes. Set `CONDUCTOR_MCP_OPERATION_CONTROLS=1` to expose cancellation to that connection. |
| `budget-changes` | Configure Sentinel enforcement for the host. See [reviewed budget adjustments](../reference/incidents.md#request-a-reviewed-budget-adjustment). |

To inventory a connection's tools and JSON Schema, run `node scripts/mcp-manifest.mjs orchestration` with the same environment. Use `conversation` or `workflow` to inspect the other entry points. Suite's opt-in `SUITE_CONDUCTOR_CAPTURED_TOOLS=1` applies to newly captured tool contexts.

For a supervision mandate that requires independent verification, set `workflowVerification` to the exact Conductor workflow `key` and Runner `jobId`. Include a `workflow_job` watch for the same identifiers in `watches`. Evaluations can record progress from other sources while verification runs. A completion checkpoint must cite the retained successful result from that exact Runner job. `supervision.create` exposes the required result in Sentinel's `context.workflow_verification` when policy is enabled.

## Limit tools on each stdio connection

Set `CONDUCTOR_SENTINEL_MCP_TOOLS` to a comma-separated list of exact names for the conversation, workflow or orchestration MCP. This filters the tools already available to the host. Unknown names, duplicates, missing credentials and observation mode fail startup. For example, an orchestration connection with `CONDUCTOR_MCP_GROUPS=budget-changes` and `CONDUCTOR_SENTINEL_MCP_TOOLS=get_current_budget_settings` exposes only the budget read.

Publish both `mcp.invoke` and `mcp.disclose` policies. Invocation binds the validated arguments, active server, tool definition and selected catalog. Disclosure binds the exact result to the allowed invocation, client credential and connection. Approval waits are connection-local. Retry identical arguments on that connection. A held disclosure reuses the result. If the connection closes after dispatch, reconcile the underlying operation before attempting it again. See [Sentinel configuration and examples](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#authorize-mcp-calls-and-responses).

For a dedicated classified connection, set `CONDUCTOR_SENTINEL_MCP_DATA_ROUTE_FILE` to an absolute, launcher-controlled file with matching project, actor, server and tool classes. Sentinel can restrict a class to a provider, runtime and destination. Changing or removing that file blocks the next call and the release of held results. Use the [classified budget example](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#restrict-classified-mcp-results-to-a-destination) to deny unclassified calls.
