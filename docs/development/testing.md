# Test Conductor

Run the workspace checks from the repository root. The test script rebuilds the TypeScript packages before running Vitest.

```sh
pnpm check
pnpm test
```

## Test the conversation integrations

Run the conversation qualification against an interpreter that has Sentinel installed with `CONDUCTOR_SENTINEL_FIXTURE_PYTHON=/absolute/path/to/python pnpm test`. It starts an isolated Sentinel service, exercises launch admission and approval redemption through Conductor, and verifies manager dispatch receipts.

To run the offline integration against the existing Suite host and managed Connect fixture, set `CONDUCTOR_SUITE_ROOT` to the Suite checkout and `CONDUCTOR_FIXTURE_PYTHON` to its prepared Python executable before running `pnpm test`. For the authenticated WebSocket integration, set `AIXAND_TEST_CONDUCTOR_ROOT` to this checkout and run the Suite Server Agents end-to-end test.

For the worker queue check, also set `CONDUCTOR_SENTINEL_FIXTURE_PYTHON` to an interpreter with Sentinel installed. Run `pnpm exec vitest run tests/conversation-manager.integration.test.ts` after building Conductor. The two cases exercise queue capacity, expiry, delivery and recovery after a lost reply on Linux, macOS and Windows. The restart case checks that a replacement companion cannot accept a new launch under a retired pairing.

On Windows the offline shared Codex fixture also needs a .NET SDK (5 or later)
on `PATH`. The test builds a temporary executable that owns the private Unix
socket and relays messages to the Python fixture. This lets the shared worker
check the listener's process identity during startup and shutdown.

## Verify a pinned Chat terminal grant

Use the offline Suite and Sentinel interpreters above. If the Suite
interpreter cannot import Carrier, set `CONDUCTOR_CARRIER_FIXTURE_PYTHON`
to an interpreter with Carrier installed. Set
`CONDUCTOR_MANAGED_CODEX_FIXTURE` to Conversation Manager's
`tests/fixtures/codex_local.py`. On Windows, set `CM_TEST_COMMAND_LAUNCHER`
to the command launcher used by the Manager fixtures.

Set `CONDUCTOR_NATIVE_TASK_TEST_UC` to the Undercurrent CLI and
`UNDERCURRENT_PYTHON_BRIDGE` to its matching Python bridge. Keep the daemon
and session host from the same build beside the CLI. A Windows build also
needs `uc-conpty/conpty.dll` and `uc-conpty/OpenConsole.exe` beside those
binaries. The packaged runtime includes both files. A bare Cargo build
needs the pinned pair from `vendor/portable-pty/conpty/x64` in Undercurrent.

```sh
pnpm exec vitest run tests/delegation-provider-start-rates.test.ts -t "pinned terminal grants"
```

Check for one passing case. Without the CLI or provider fixtures the case
can skip. It starts a daemon in a temporary home, checks independent review
for direct and delegated terminals, and verifies recovery after revocation.
If launch delivery is uncertain, reconcile the original operation before
trying a new launch. A missing terminal runtime can produce that outcome
even after approval succeeds.
