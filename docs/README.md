# Conductor documentation

Start with the [quickstart](getting-started/quickstart.md) to inspect a local
scheduler and verify a document. Use the [architecture guide](architecture.md)
to trace a request from its caller to the service that executes it.

## Set up and operate Conductor

| Goal | Guides |
| --- | --- |
| Prepare a checkout | [Build from source](getting-started/installation.md) · [Troubleshooting](troubleshooting.md) |
| Run a conversation | [Local Manager host](guides/conversations.md) · [Suite projects](guides/suite-projects.md) · [Suite Chat](guides/suite-chat.md) |
| Assign and review work | [Delegation](guides/delegation.md) · [Parallel assignments](guides/delegation-groups.md) · [Work Manager](guides/work.md) |
| Monitor work and schedule actions | [Supervision](../packages/orchestration/supervision/README.md) · [Automation](guides/automation.md) |
| Connect tools | [MCP servers](guides/mcp.md) · [Workflow controls](guides/workflows.md) |
| Find a receipt | [Operations](guides/operations.md) · [Local activity](guides/activity.md) |

## Build and run workflows

| Goal | Guides |
| --- | --- |
| Author a workflow | [TypeScript SDK](../packages/workflow/authoring/README.md) · [Authoring API](../workflow/ir/docs/authoring.md) · [IR language](../workflow/ir/docs/README.md) |
| Reuse a workflow | [Published definitions](../packages/workflow/definitions/README.md) · [Composition](../packages/workflow/composition/README.md) |
| Execute durable jobs | [Runner](../workflow/runner/docs/README.md) · [Python client](../workflow/runner/python/README.md) · [Recovery](../workflow/runner/docs/lifecycles/recovery.md) |
| Try an example without a provider | [Conditional verification](../workflow/ir/examples/branching/README.md) · [Job replay](examples/runner.md) |
| Work with a managed agent | [Compile restricted Python](../workflow/ir/examples/python/README.md) · [Run a two-turn conversation](../workflow/ir/examples/real-agent/README.md) |

## Configure Sentinel policy

[Configure the host and rotate credentials](guides/sentinel.md) before
applying the policy for the relevant operation.

| Area | Reference |
| --- | --- |
| Conversations | [Permissions](reference/conversation-policy.md) · [Quotas](reference/quota.md) · [Provider fallback](reference/start-fallback.md) · [Chat metering](reference/chat-metering.md) |
| Execution | [Native launches](reference/native.md) · [Data routes](reference/data-routes.md) · [Shared processes](reference/shared-processes.md) |
| Delivery | [Turn admission](reference/turn-policy.md) · [Queued messages](reference/queue.md) · [Supervised follow-ups](reference/supervised-delivery.md) |
| Work and delegation | [Work controls](reference/work-policy.md) · [Delegation budgets](reference/delegation-budgets.md) · [Supervision and automation](reference/supervision-policy.md) |
| Workflows | [Admission and metering](reference/workflow-policy.md) · [Incident response](reference/incidents.md) · [Cross-scope access](reference/cross-scope.md) |

## Contribute

- [Contribution guide](../CONTRIBUTING.md) and [test environments](development/testing.md)
- [Conductor packaging](development/packaging.md), [Runner builds](../workflow/RUNNER.md) and [Runner upgrades](../workflow/RUNNER_UPGRADE.md)
- [Documentation publication](publication.md)
