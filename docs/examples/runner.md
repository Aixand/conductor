# Submit a job and recover its receipt

Use a temporary Runner service to verify a document and retrieve the same job
after disconnecting. This example requires a [Runner build](../getting-started/installation.md#build-runner)
and two terminals. Run both from `workflow/runner`.

## Start an isolated service

In the first terminal, print the new home path and leave the service running.

```sh
demo="$(mktemp -d)"
printf '%s\n' "$demo"
./target/debug/runner --home "$demo" serve
```

In the second terminal, replace the path with the one printed above.

```sh
demo=/absolute/path/from/first/terminal
./target/debug/runner --home "$demo" health
./target/debug/runner --home "$demo" submit examples/verify.json \
  --inputs examples/inputs.json --key verifier-demo
```

Save `job.id` from the submission. A queued job has already been accepted.
Runner will continue working if the client exits.

## Retrieve the result

Use the key if you lost the submission reply. Substitute the returned `id`
for `JOB-ID` in the commands below.

```sh
./target/debug/runner --home "$demo" lookup verifier-demo
./target/debug/runner --home "$demo" events JOB-ID --follow
./target/debug/runner --home "$demo" result JOB-ID
```

Expect `state` to be `completed`. The outer `result` contains the workflow's
named outputs. This [workflow](../../workflow/runner/examples/verify.json)
names its output `result`, so the verdict is at `result.result.passed`.

## Check replay

Repeat the exact submit command. The response has the same `job.id` and
`replayed: true`. Reusing the key with changed inputs conflicts. Use a fresh
key only when you intend to run a separate job.

Stop the foreground service with Ctrl+C. Restart it with the same home to
look up the job again, or discard the temporary home after shutdown. See
[restart behavior](../../workflow/runner/docs/lifecycles/recovery.md) for
jobs interrupted while an external effect was in flight.
