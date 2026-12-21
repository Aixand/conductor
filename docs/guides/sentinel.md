# Configure Sentinel

Set `CONDUCTOR_SENTINEL_URL` to an HTTPS or loopback HTTP origin on the trusted
host. Configure `CONDUCTOR_SENTINEL_PROJECT`, `CONDUCTOR_SENTINEL_ACTOR` and
the matching `CONDUCTOR_SENTINEL_TOKEN`. Keep these credentials out of tool
arguments and workflow inputs. Use `CONDUCTOR_SENTINEL_MODE=enforce` when a
decision must block dispatch.

## Observe a Sentinel policy change

Create a reviewed policy change in Sentinel using the project and client actor that will run the Conductor host. In that host, set `CONDUCTOR_SENTINEL_MODE=observe`, `CONDUCTOR_SENTINEL_OBSERVE_CHANGE` to the pending change ID, and `CONDUCTOR_SENTINEL_OBSERVE_OPERATION` to the exact operation to sample, for example `workflow.submit`. Use the normal Sentinel URL, project, actor, and client credential. Other operations use the active-policy preview.

For the selected operation, Sentinel saves the active and candidate effects, applicable policy revisions, and evidence gaps in the project audit. Conductor logs the candidate effect in `sentinel_preview` and reports an unreachable or unavailable comparison as `sentinel_preview_unavailable`. Both diagnostics include the change ID, and operations proceed in observe mode. Query the durable comparisons by change ID in Sentinel. [Sentinel observation endpoint](https://github.com/Aixand/sentinel/blob/main/docs/operations/policy-publication.md#observe-a-proposed-policy-before-publication)

## Qualify a Sentinel policy promotion

The native workflow qualification exercises a project policy covering `workflow.submit`. The staged Sentinel instance withholds publication until a report tied to the exact proposal passes the denial, independent approval, owner rejection, and exact replay tests. In the example, the owner rejection is a real Runner preflight refusal for missing inputs. The replay case checks that Conductor returns the same job receipt with one Runner submission. After qualification, the test publishes the proposal and verifies the resulting enforcement. [Workflow qualification test](../../tests/workflow-control.test.ts), [Sentinel promotion setup](https://github.com/Aixand/sentinel/blob/main/docs/operations/policy-publication.md#require-qualification-before-staged-enforcement)

## Use registered Sentinel services

[Register the service in Sentinel](https://github.com/Aixand/sentinel/blob/main/docs/reference/identity.md#register-a-service-identity) before issuing credentials. Use a separate service for each Conductor host, Runner and usage reporter. Keep the configured project and actor identical to their registration. Set `CONDUCTOR_SENTINEL_MODE=enforce` on the submitting host. The [native workflow test](../../tests/workflow-control.test.ts) uses these grants.

| Process | Endpoint permissions | Owner binding |
| --- | --- | --- |
| Conductor submitter | `evaluate` | `workflow.submit` on scope `suite` and route `runner` |
| Runner with root budgets | `evaluate`, `evaluateRunnerBudgetAdmission`, `ingestEvent`, `checkRunDispatchBudget`, `showRun` | `job.run` on scope `suite` and route `native-effect-test` |
| Receipt reporter | `recordTokenUsage`, `recordCost`, `correctCost` | `report_for` includes the Runner service ID, `token_sources` contains only `run_receipt` and `cost_sources` contains only `provider_charge` |

The test also grants `recordTokenCheckpoint` to verify that the token source restriction blocks checkpoints. A production receipt reporter can omit that endpoint. Authorize the provider account separately in Sentinel before sending an invoice. For strict workflow stages, use the [workflow meter permissions](https://github.com/Aixand/sentinel/blob/main/docs/reference/identity.md#register-a-service-identity).

For Suite Codex workflows with a dedicated registered meter, set `require_turn_claim` to `true` and restrict `token_sources` to `workflow_stage`. The [integrated fixture](../../tests/fixtures/sentinel-host.py) uses `CONDUCTOR_SENTINEL_FIXTURE_TURN_CLAIMS=1` to test the Suite owner against both budget paths. Conductor needs `evaluateWorkflowAdmission` for workflow admission. Runner needs `closeRunnerBudgetAdmission` to retire unstarted budgets and `closeRunnerContinuationReview` to retire continuation reviews. Include these operations where those paths are enabled.

Replace the example scope and routes with the ones configured on each trusted host. Enable `RUNNER_SENTINEL_ROOT_BUDGETS=1` for this workflow. A typed Sentinel `service_forbidden` response stops an enforcing submission with `policy_denied` before dispatch. A retired key loses authentication. Check queued jobs and pending approvals before retiring their service. A replacement key scheduled for the same service retains its grant.

## Rotate Sentinel credentials

Schedule the change with [Sentinel's local credential command](https://github.com/Aixand/sentinel/blob/main/docs/reference/identity.md#schedule-a-credential-rotation) and supply the replacement token to the trusted Conductor host before the scheduled time. Keep the current token in place. Configure the pair for each service that uses Sentinel.

| Purpose | Current token | Scheduled replacement |
| --- | --- | --- |
| Policy client | `CONDUCTOR_SENTINEL_TOKEN` | `CONDUCTOR_SENTINEL_NEXT_TOKEN` |
| Conversation meter | `CONDUCTOR_SENTINEL_TURN_METER_TOKEN` | `CONDUCTOR_SENTINEL_TURN_METER_NEXT_TOKEN` |
| Delegation meter | `CONDUCTOR_SENTINEL_DELEGATION_METER_TOKEN` | `CONDUCTOR_SENTINEL_DELEGATION_METER_NEXT_TOKEN` |
| Payer operator | `CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN` | `CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_NEXT_TOKEN` |
| Cross-scope workflow source | `CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_TOKEN` | `CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_NEXT_TOKEN` |
| Native Runner | `RUNNER_SENTINEL_TOKEN` | `RUNNER_SENTINEL_NEXT_TOKEN` |
| Standalone IR budget client | `AIXAND_IR_SENTINEL_TOKEN` | `AIXAND_IR_SENTINEL_NEXT_TOKEN` |

Start the host with the pairs it needs. Use distinct reader and source credentials. After an HTTP 401, Conductor presents the scheduled replacement with a fingerprint of its predecessor. Sentinel checks the time window and the exact relationship before processing the request. A successful switch applies to subsequent calls with that credential. Policy denials and missing grants cannot trigger a switch. A transport retry uses the original request body and credential.

After cutover, move the active token into the current setting and clear the replacement setting on the next deployment. Each process can switch once per configured pair. Runner dispatch grants stay tied to their original job and budget authority. Configure each owner service separately. Keep all token values out of project files, logs and agent prompts.
