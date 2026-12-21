# Aixand Conductor for Python

`aixand-conductor` is the Python client for the local Aixand Runner service.
It connects through the shared local-runtime IPC library. Install the native
[Conductor CLI](https://github.com/Aixand/conductor/blob/main/docs/getting-started/installation.md)
and Runner service separately if you need them.

## When to use this client

Use it when a Python application needs to submit durable workflows, follow their
events, inspect results, or cancel work. For direct agent/message composition,
use [Aixand Python](https://github.com/Aixand/aixand-suite/blob/main/sdks/python/README.md). For execution definitions,
use [IR](https://github.com/Aixand/conductor/blob/main/workflow/ir/README.md). Runner owns scheduling and job storage.

## Installation

Use a Python 3.11 or newer environment.

```sh
python -m pip install --pre aixand-conductor
```

If you previously used `aixand-suite-runner-client`, change
`from runner_client import Client` to `from aixand_conductor import Client`.
Both packages can coexist during migration.

Install the [native Runner service](https://github.com/Aixand/conductor/blob/main/workflow/runner/README.md#installation) separately. The
client and service must use the same local state home and an OS identity allowed
to access its IPC endpoint. Do not start two services against one home.

## Submit your first job

This checkout includes a data-only verifier requiring no provider login. From
`workflow/runner`, start an installed Runner in one terminal:

```sh
runner --home .runner-python-demo serve
```

In another terminal, from that same directory and with the client installed:

```sh
python examples/submit.py --home .runner-python-demo --key python-verifier-demo
```

The [example](https://github.com/Aixand/conductor/blob/main/workflow/runner/examples/submit.py) submits [the verifier workflow](https://github.com/Aixand/conductor/blob/main/workflow/runner/examples/verify.json),
follows its events, and prints the final result. Expect a completed job and an
exported verifier result with `passed: true`. A successful submission only proves
acceptance. Inspect the final outcome and application result separately.

For an existing service, use its absolute home rather than creating the demo
service. A minimal connection check is:

```python
from aixand_conductor import Client

client = Client(home="/absolute/path/to/runner-home")
print(client.health())
```

Replace the path with the actual local home; on Windows use its native absolute
path. `health()` verifies service connectivity, not workflow completion.

## Handle retries, errors, and cleanup

Keep the submission key and job ID. After a timeout, retry the exact submission
with the same key or use `lookup(key)`. Changed content conflicts.

For a Runner that advertises `job_control_receipts` version 1, use
`control_job(control)` to request a hold, release, cancel or resume. Pass the
same control object to `control_receipt(control)` to check the outcome after a
timeout. Existing Runner versions without that capability still support the
older client operations.

See [retry/error recovery](https://github.com/Aixand/conductor/blob/main/workflow/runner/python/docs/lifecycles/recovery.md), [observation](https://github.com/Aixand/conductor/blob/main/workflow/runner/python/docs/lifecycles/observation.md) and [operation reference](https://github.com/Aixand/conductor/blob/main/workflow/runner/python/docs/reference/operations.md) for cancellation and native reconciliation limits.

When finished with the demo, stop its foreground Runner with Ctrl+C. Retain the
demo home for history, or remove only that disposable directory after service
shutdown. Closing a Python client request does not stop the service or its jobs.

## Further documentation

- [Runner installation and lifecycle](https://github.com/Aixand/conductor/blob/main/workflow/runner/docs/installation.md)
- [Local protocol and limits](https://github.com/Aixand/conductor/blob/main/workflow/runner/README.md#local-protocol-and-storage)
- [Workflow amendments and continuations](https://github.com/Aixand/conductor/blob/main/workflow/runner/README.md#editing-and-chaining-runs)
- [Client implementation](https://github.com/Aixand/conductor/blob/main/workflow/runner/python/aixand_conductor.py) and [package metadata](https://github.com/Aixand/conductor/blob/main/workflow/runner/python/pyproject.toml)

[Conductor](https://github.com/Aixand/conductor/blob/main/README.md) · [Client license](https://github.com/Aixand/conductor/blob/main/workflow/runner/python/LICENSE)

## Component architecture

Read the [component architecture docs](https://github.com/Aixand/conductor/blob/main/workflow/runner/python/docs/README.md) for ownership, lifecycles, integrations and source/test maps.
