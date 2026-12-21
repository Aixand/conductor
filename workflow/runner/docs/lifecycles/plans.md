# Mutable plans, holds and continuations

A job's original submission and request digest remain immutable. Version-two native plans and workflow graphs gain a separate execution plan beginning at revision 1. Plan mutations share SQLite serialization with operation claims and finalization, so edits cannot retroactively rewrite started work.

```mermaid
flowchart LR
  accTitle: Mutable execution plan lifecycle
  accDescr: An open plan may be held and amended before finalization. Operation claims lock their groups. Finalization seals the plan, and successful completion readies registered child continuations.
  O[Open revision] --> H[Hold upcoming work]
  H --> A[Amend unclaimed groups]
  A --> O
  O --> C[Claim locks a group]
  C --> O
  O --> F[Finalizing]
  F --> X[Closed outcome]
  X --> K[Completed parent readies children]
```

## Plan and task contract

| Dimension | Values / rule |
| --- | --- |
| Phase | `legacy` for revision 0; mutable `open`, `finalizing`, `closed` |
| Hold | Blocks new unclaimed work and successful final sealing; already claimed work may proceed |
| Operation status | `claimed`, `completed`, `failed`, `uncertain`; snapshot maps invocation ID to retained state |
| Locked groups | Any group with an operation row is locked, including definitions, dependencies and chat policy |
| Amendment identity | Job plus key replays same request; changed content conflicts |
| Revision race | `expected_revision` must equal current revision, else `revision_conflict` |
| Removed IDs | Retired permanently; reintroduction requires a new identity |
| Finalization | Delivery claim or revision seal moves to finalizing; later edits fail `run_finalizing` |

An amendment validates workflow size, effective engine pin and preflight before the store rechecks races. Format/version, context, identity and declared run inputs stay fixed. Graph chat and retry policies may change only where locked-group checks permit. Authoring metadata is stored separately. Waiting/ready continuation mappings protect named parent exports from disappearing.

A `plan` snapshot includes revision, workflow, authoring, phase, held, engine digest, locked groups, operations and `status_sequence`. The last field is the maximum event sequence for that job, useful for correlating a snapshot with observations. `inspect` still returns the original submission; use `plan` for effective work.

Sentinel effect approvals for an IR binding in an editable graph bind to the current plan revision and hold generation. A hold leaves the binding waiting before dispatch. After release or an amendment, Runner obtains any required approval under the new revision or generation, rechecks the current budget and deadline, and records `binding_dispatch_claimed` in the same transaction that verifies the current plan.

### Binding retry policy v1

Set `retryPolicies` on a resumable graph v2 and name exact `aixand.project.chat@1.0.0` invocation IDs. Each policy has `version: 1`, `maxAttempts` from 2 to 8 including the first attempt, and `delayMs` from 1 to 60,000. For example, `"retryPolicies":{"review":{"version":1,"maxAttempts":3,"delayMs":1000}}`. Runner advertises `workflow_binding_retry: [1]`.

With durable receipts, Runner advances only when the configured effect owner returns a `retry_rejection` matching the exact attempt ID and ordinal. The Suite graph host records a refusal for SQLite busy or locked errors during launch preparation before persisting chat intent. Older hosts signal refusal with `retryable_effect_rejected`. A project can require durable receipts with [Runner effect policy](../../README.md#sentinel-policy-for-runner-effects). An accepted chat report failure, permission failure, and other owner rejections use their existing outcome rules. Transport failure leaves the current attempt uncertain. Explicit resume sends its sealed request again using the same job and step effect identity so the owner can recover an earlier acceptance.

Runner journals the deterministic attempt ID and next eligible time before retrying. A restart respects the saved time and tries the same ordinal. At the limit, Runner records `retry_exhausted` and follows the regular graph failure path. Cancellation interrupts the delay and closes the retained effect identity through the existing cleanup. Existing graphs without a policy follow their current transport reconciliation behavior.

## Legacy adoption

`enable_edits` supports native plans and flat graphs. It validates and pins a v2 candidate, persists a pending adoption, requests suspension and converts only after the job leaves running state. Started definitions and native requests are reconstructed from retained checkpoints/events; the adopted plan starts held at revision 1. Delivery already begun or settled work cannot be adopted. A started nonresumable SDK run fails `opaque_resources`; its scope must stay alive and follow-up work belongs in a continuation. A request can return `adoption_pending` after waiting; retry the same request rather than inventing another conversion.

## Continuation state contract

| State | Transition / meaning |
| --- | --- |
| `waiting` | Parent not yet completed, including uncertain parent |
| `ready` | Parent completed; dispatcher can map JSON inputs and preflight |
| `submitted` | Child job creation and parent/child link committed atomically |
| `skipped` | Parent failed, cancelled or blocked |
| `blocked` | Permanent mapping/preflight/pin error or conflicting/cancelled child key |
| `cancelled` | Registration cancelled before child submission |

A parent accepts at most 100 registrations. Parent plus registration key deduplicates the target template and `input_map`. The service replaces the target key with `runner:continuation:` plus a digest of parent ID and registration key. Mappings use JSON pointers into the full parent result; child inputs must be declared, supplied, mapped or defaulted. Template preflight happens at registration; concrete preflight and engine pin comparison happen after mapping. The dispatcher polls every 250 ms and leaves transient host errors ready for retry.

Child metadata carries `parent_job_id` and `root_job_id`. Agent context inherits application/project context while removing parent run/step/title and selected Suite stage fields; explicit child context overlays it. After a child exists, cancelling the registration fails `child_submitted` with its ID; cancel the child itself. Continuations create separate jobs, not replacement attempts in a settled parent.

[Plan store and GraphControl](../../src/plans.rs), [service mutation handlers and dispatcher](../../src/service.rs), [amendment/adoption/continuation tests](../../tests/amendments.rs), [IR control contract](../../../ir/crates/aixand-ir-runner/src/control.rs).

## CLI editing and continuation recipes

From `workflow/runner`, use the same home as the service. These arguments follow `runner --home HOME`:

```sh
runner --home HOME plan JOB-ID
runner --home HOME amend JOB-ID revised-workflow.json --key EDIT-KEY --revision N --authoring canvas.json
runner --home HOME hold JOB-ID
runner --home HOME release JOB-ID
runner --home HOME enable-edits JOB-ID --key ADOPT-KEY
runner --home HOME continue JOB-ID child-submission.json --key LINK-KEY --input-map mapping.json
runner --home HOME continuations JOB-ID
runner --home HOME cancel-continuation LINK-ID
runner --home HOME runs
```

`mapping.json` can contain `{"previous_result":"/result"}`. Empty pointer `""` selects the whole parent result; nonempty pointers begin with a declared export. Opaque handles cannot cross jobs. Use the exact original edit/key after a lost reply; fetch the new revision and use a new edit key after a revision conflict. Python wrappers cover plan mutations and continuations; history uses `Client.request("runs", ...)`, with no `runs()` convenience method. See [client operations](../../python/docs/reference/operations.md).
