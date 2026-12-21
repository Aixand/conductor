# How Conductor coordinates work

A caller submits a request through a CLI, an MCP tool or a TypeScript service.
Conductor records the request and the service responsible for carrying it out.
This lets a second client find the outcome even if the first client lost its
connection.

## Follow a request

Consider a scheduled workflow. The scheduler records an occurrence when a
trigger fires. Workflow Control resolves the selected definition and asks
Runner to accept a job. Runner stores the job, executes its steps and retains
the result. Each layer answers a different question.

| Question | Where to look | Identifier to keep |
| --- | --- | --- |
| Did the trigger fire? | [Automation history](guides/automation.md) | Schedule ID and occurrence |
| Which workflow was selected? | [Definition registry](../packages/workflow/definitions/README.md) | Scope, definition ID and content digest |
| Did the execution service accept it? | [Workflow Control](guides/workflows.md) | Submission key, route and job ID |
| What happened during execution? | [Runner](../workflow/runner/docs/README.md) | Job ID and event cursor |
| Did the output meet the caller's requirement? | [Application result](examples/runner.md) | Named workflow output |

If the submit reply is lost, keep the same key and content. A new key can
create a second job. When a step contacts another service, reconcile any
unconfirmed effect with that service before resubmitting. See [Runner recovery](../workflow/runner/docs/lifecycles/recovery.md).

## Find the responsible package

| Source | Responsibility |
| --- | --- |
| [Core operations](../packages/core/operations/src) | Shared operation contracts, storage helpers and Sentinel policy client |
| [Integrations](../packages/integrations) | Adapters for Manager Suite, Connect and Runner |
| [Conversation](../packages/orchestration/conversation/src) and [delegation](../packages/orchestration/delegation/src) | Track sessions, turns, assignments and reports against the chosen owner |
| [Work](../packages/orchestration/work/src) and [supervision](../packages/orchestration/supervision/README.md) | Coordinate Work Manager items, execution attempts, monitors and reviews |
| [Automation](../packages/orchestration/automation/src) and [host](../packages/orchestration/automation-host/src) | Persist schedules and occurrences, receive triggers and dispatch to configured targets |
| [Operation management](../packages/orchestration/operation-management/src) | Present a common view of authorized operations across services |
| [MCP servers](../packages/mcps/src) | Expose selected tools over stdio |
| [Workflow packages](../packages/workflow) | Author documents, publish revisions and compose reusable workflows |
| [Workflow Control](../packages/orchestration/workflows/src) | Bind submissions and controls to a scope and Runner route |
| [Workflow IR](../workflow/ir/docs/README.md) | Validate portable documents and execute operations through host bindings |
| [Runner](../workflow/runner/docs/README.md) and [Python client](../workflow/runner/python/docs/README.md) | Store and execute durable jobs and expose them through local IPC |

## State and permissions

The Conductor journal, Runner home and Manager stores have separate owners.
Keep the original directories, scope and routing configuration when reconnecting.
The [operations view](guides/operations.md) assigns a common `op_` ID. Keep
the underlying native IDs too, since service-specific controls use them.

A host can ask [Sentinel](guides/sentinel.md) to authorize a request. A
downstream service may independently require approval, and permission to
start a job may exclude reading its inputs or outputs. Keep credentials in
the trusted host and out of portable workflow documents.
