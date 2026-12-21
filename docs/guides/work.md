# Coordinate Work Manager items

Work Manager stores the item, assignment and acceptance decision. Conductor
connects a particular version of that item to a workflow or delegated attempt
and tracks the result through review.

Run `pnpm --silent work --help` on the intended host. The command set depends
on whether the host supplies a managed binding.

## Inspect a local item

For the local Work Manager adapter, configure the following values in the
host environment. Use a workspace and actor already registered with Work Manager.

| Variable | Value |
| --- | --- |
| `CONDUCTOR_WORK_MANAGER_PYTHON` | Python executable with Work Manager installed |
| `CONDUCTOR_WORK_MANAGER_DATABASE` | Path to the Work Manager database |
| `CONDUCTOR_WORK_MANAGER_WORKSPACE` | Work Manager workspace ID |
| `CONDUCTOR_WORK_MANAGER_ACTOR` | Work Manager actor ID |
| `CONDUCTOR_STATE_DIR` | Absolute private directory for Conductor receipts |
| `CONDUCTOR_WORK_SCOPE` | Scope for local execution, falling back to `CONDUCTOR_WORKFLOW_SCOPE` |

Replace the placeholder with an existing item UUID. Inspect the current
version, assignment and blockers before authorizing work.

```sh
printf '%s\n' '{"workItemId":"<item-uuid>"}' | pnpm --silent work inspect-item
```

For a [workflow](workflows.md), configure the Runner home and route. For a
[delegated conversation](delegation.md), configure the Manager descriptor
and workspace. The [request schemas](../../packages/orchestration/work/src/contracts.ts)
define the inputs for each kind of execution.

## Follow an attempt

Keep the key supplied to `work run`. Use it to read the retained attempt.

```sh
printf '%s\n' '{"key":"<original-key>"}' | pnpm --silent work inspect
```

Use `sync` to reconcile the execution and `sync-progress` to report progress.
Check the current Work Manager version before review or completion. A
successful execution can still require review of its evidence. See
[Work policy and acceptance](../reference/work-policy.md) for the permissions
required to change assignments, reopen work or accept an exception.

## Use a managed binding

When the host sets `CONDUCTOR_WORK_BINDING_FILE`, the CLI exposes the
[managed operator commands](../../packages/orchestration/work/src/operator.ts).
The [host](../../packages/orchestration/work/src/host-runtime.ts) checks the
binding against the active project, scope and Sentinel identity.

Use `preview-work-plan` to capture the proposed work. Review the saved
revision and digest before `approve-work-plan`. Start that revision with
`start-work-plan` and a stable key, then use `inspect-work-run` to follow the
original attempts. If the binding changes, check it with the host operator
before continuing.
