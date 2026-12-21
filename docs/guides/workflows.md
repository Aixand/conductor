# Control a workflow with Runner

Workflow Control connects an MCP client to a running [Runner service](../../workflow/runner/README.md).
Try the [job replay example](../examples/runner.md) to check the service before connecting a client.

## Connect to the service

Run `pnpm --silent workflow:mcp` to expose workflow controls over stdio. Set `CONDUCTOR_STATE_DIR` to the absolute operation journal directory, `WORKFLOW_RUNNER_HOME` to the absolute home of the running local Runner, and `CONDUCTOR_WORKFLOW_SCOPE` to the authorized workspace scope. Keep those settings stable when reconnecting. `CONDUCTOR_WORKFLOW_ROUTE` pins an explicit route ID when sharing an existing facade journal.

Set `CONDUCTOR_WORKFLOW_DEFINITIONS_HOME` and `CONDUCTOR_IR_CLI` to enable submission by exact definition reference. Use `workflow_capabilities` to discover the selected runtime's capabilities and retain the original submission key for results, cancellation, amendments, event paging, and continuation controls.

## Read a control receipt

Conductor returns a limited job receipt for `cancel_workflow` and `resume_workflow`, even when an older Runner sends the entire job. The receipt includes the job ID, state, submission key and digest, timing, cancellation status and any error code. Use `inspect_workflow` for submission details and `get_workflow_result` for output. Each read requires its own authorization when Runner workflow access controls are enabled. Upgrade Runner as well to protect direct IPC callers.

Hold, release, edit enablement and amendment return plan status with `plan_payload_withheld: true`. Use `get_workflow_plan` for the plan and authoring data. An answer to a human wait returns the wait ID, job, call, timing and resolution with `wait_payload_withheld: true`. Use `read_workflow_human_waits` for prompts and answers. These limits also apply to recovered replies.

## Cancel a continuation

Keep the parent submission key, continuation registration key and returned continuation ID. After a lost registration reply, retry with the original target, inputs and mapping. For `cancel_workflow_continuation`, pass the parent submission key and continuation ID. Conductor uses the journal and Runner's `workflow_bound_continuation` version 1 capability to cancel the exact registration without listing siblings. Older Runners and registrations outside this journal require an authorized history lookup. Once a child has been submitted, use the child's own cancellation policy.

The Conductor policy `workflow.cancel_continuation` receives the continuation ID as `resource_id`, with `context.parent_job_id` and `context.continuation_id`. Runner independently checks `runner.workflow.cancel_continuation` with the parent as `resource_id` and `context.job_id`, plus the same `context.continuation_id`. See [Runner workflow controls](../../workflow/runner/README.md#sentinel-policy-for-workflow-controls).

If both hosts require approval for cancellation, approve the Conductor request first. Supply its ID through `CONDUCTOR_SENTINEL_APPROVAL_ID` and set `CONDUCTOR_SENTINEL_APPROVAL_OPERATION` to the original submission key. For a continuation, use the parent key. If Runner returns its own approval ID, review that request separately. Retry with the original Conductor approval and identical target. Conductor rechecks the policy, target, deadline and reviewer credential before returning to Runner. Changing the continuation ID requires a new decision. [Emergency review rules](https://github.com/Aixand/sentinel/blob/main/docs/guides/python.md#authorize-an-emergency-workflow-cancellation) also require an authenticated incident responder and a reason.

## Submit a composition

Submitting a prepared composition through Workflow Control requires its definition registry. Each pinned root and child must be published and active. Sentinel receives the root reference and the intent digest of the full composition. Configure the same registry and scope on Runner to serialize the final revision check with admission, including requests from the Suite workflow gateway. [Runner definition admission](../../workflow/runner/README.md#workflow-definition-admission)

## Answer a human wait

`read_workflow_human_waits` lists approval requests for a workflow and its subworkflows. An operator-controlled MCP host can set `CONDUCTOR_WORKFLOW_RESPONDER` to enable `answer_workflow_human_wait` under the configured identity. [Workflow approval rules](../../packages/workflow/composition/README.md#human-approval-v3)
