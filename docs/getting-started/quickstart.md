# Run Conductor locally

Check that the scheduler can open a private journal, then run a document through
the built-in verifier. Both exercises work without a provider account. Follow
the [build instructions](installation.md) for the exercise you choose.

## Inspect an empty scheduler

After building the TypeScript packages, run these commands in a fresh POSIX
shell from the repository root. Use a temporary directory so the example
cannot dispatch any of your existing schedules.

```sh
export CONDUCTOR_STATE_DIR="$(mktemp -d)"
export CONDUCTOR_AUTOMATION_SCOPE=demo
export CONDUCTOR_OPERATIONS_SCOPE=demo

pnpm --silent automation check
printf '%s\n' '{}' | pnpm --silent automation list
printf '%s\n' '{"kind":"schedule","limit":10}' | pnpm --silent operations list
```

The first command returns `{"ready":true}`. The second returns `[]`.
The last command shows an empty `operations` array and the journal sources
that the operations service can read. This checks local storage and routing.
A real [schedule](../guides/automation.md) also needs a configured target and
a running worker.

Close the shell when finished. The temporary state directory contains only
this example's journals. For real operations, use a stable private directory
and the same scope every time you reconnect.

## Verify a document

From the repository root, run the Rust CLI on the [verifier workflow](../../workflow/ir/examples/verifier.json)
and its [sample inputs](../../workflow/ir/examples/verifier-inputs.json).

```sh
cargo run --locked --manifest-path workflow/ir/Cargo.toml -p aixand-ir-cli -- \
  run workflow/ir/examples/verifier.json --inputs workflow/ir/examples/verifier-inputs.json
```

The workflow builds a document from the input fields and calls
`verifier.verify` version `1.0.0`. The body contains the required term
`workflow`, so the result is

```json
{
  "result": {
    "issues": [],
    "passed": true,
    "summary": "Verification passed"
  }
}
```

Try a document without that term. Use a separate file to keep the original fixture intact.

```sh
inputs="$(mktemp)"
printf '%s\n' '{"title":"Notes","body":"A short description."}' > "$inputs"
cargo run --locked --manifest-path workflow/ir/Cargo.toml -p aixand-ir-cli -- \
  run workflow/ir/examples/verifier.json --inputs "$inputs"
```

The workflow still completes. Check `result.passed` and `result.issues` to
decide whether to accept the document. To choose a different next step based
on this value, see the [branching example](../../workflow/ir/examples/branching/README.md).
To retrieve a result after disconnecting, [run a durable job](../examples/runner.md).
