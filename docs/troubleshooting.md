# Troubleshoot Conductor

Start with the original operation key, workspace scope and service home. A new
key or a fresh state directory can start separate work and hide the receipt
you need to recover.

## The command cannot find a module in dist

Check `node --version` and `pnpm --version` against [package.json](../package.json).
Run `pnpm install --frozen-lockfile` and `pnpm build` from the repository root.
For a stdio client, run the server with `pnpm --silent` so package-manager
messages stay out of the protocol stream.

## Cargo cannot select the Undercurrent adapter

Runner resolves a local dependency with an exact version. If your adjacent
Undercurrent checkout is on another release, build a committed Conductor
snapshot in a separate directory. These commands leave the sibling checkout
and both lockfiles untouched.

```sh
scratch="$(mktemp -d)"
mkdir "$scratch/conductor"
git archive HEAD workflow | tar -x -C "$scratch/conductor"
python3 -B scripts/runtime/dependencies.py --output "$scratch/undercurrent"
cd "$scratch/conductor/workflow/runner"
cargo build --locked
```

Use this copy for both terminals in the [Runner example](examples/runner.md).
The archive contains committed workflow files only. For a previously downloaded
archive, pass `--archive /absolute/path/to/undercurrent.tar.gz` to the Python helper.

## A schedule is ready but nothing runs

`automation check` confirms that the scheduler opened. If creation returns
`target_unavailable`, configure the target's owner on that host. Check the
schedule's revision, active window, suspension and occurrence history with
`automation inspect`. The worker must run `automation serve` or `automation tick`
to dispatch eligible occurrences. Both commands can start real work.
See [automation](guides/automation.md).

## The operations list is empty

Confirm that the reader uses the original `CONDUCTOR_STATE_DIR`, the intended
`CONDUCTOR_OPERATIONS_SCOPE` and the relevant owner settings. Check the
`sources` array before assuming a job is missing. Runner jobs also need the
correct home and workflow scope. See [activity sources](guides/activity.md).

## A request timed out or needs approval

Look up the existing receipt with the original owner. For a direct Runner
submission, use `runner --home HOME lookup KEY`. For a governed operation,
use the approval ID and operation key from the original request. If both
Conductor and Runner require review, handle each decision separately.
An uncertain external effect needs reconciliation before you try another
launch. See [workflow controls](guides/workflows.md) and [Sentinel setup](guides/sentinel.md).
