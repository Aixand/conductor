# Build the Conductor product

Conductor has its own version in `package.json` and `installation.toml`. The [native build workflow](../../.github/workflows/qualify-product.yml) packages Linux x86-64 GNU, Apple silicon macOS and Windows x86-64 on separate hosts. The product carries its private Node runtime and exports the `conductor` command. Suite runs the same installed JavaScript modules with its packaged Node. Store workspace state separately from the product prefix.

For Linux, run from the Conductor root with pnpm dependencies installed. Set
`CONDUCTOR_NODE_ROOT` to the distribution pinned by
`scripts/runtime/dependencies.lock.json`. Use a fresh output directory for each
candidate.

```sh
suite="$(realpath ../aixand-suite)"
out="$(mktemp -d)"
python3 -B "$suite/scripts/dev/cli.py" --project "$PWD" package --product conductor --output "$out/artifact"
python3 -B "$suite/scripts/dev/cli.py" --project "$PWD" verify --artifact "$out/artifact" --install --report "$out/verification.json"
python3 -B "$suite/scripts/dev/cli.py" --project "$PWD" export-release --artifact "$out/artifact" --report "$out/verification.json" --output "$out/handoff"
python3 -B "$suite/scripts/release/product-bundle.py" conductor --handoff "$out/handoff" --output "$out/bundle"
(cd "$out/bundle" && sha256sum -- *.tar.gz > SHA256SUMS)
```

Pass the exact verified handoff to Suite's `package-linux.py` with
`--conductor-product`. Suite Shared can reuse the matching product-engine receipt.
Suite Isolated installs a private copy. Chat, workflow and Automation entry points
follow the selected product release, with their existing workspace state paths.

Use `qualify-product-update-engine.mjs --product conductor` in the Suite checkout
to qualify a newer Conductor release against a fixed Suite runtime. Supply the
previous product, the candidate archive and manifest, and the pinned `--ir-cli`.
The native qualification checks that Suite selects the new runtime, recovers the
original workflow receipt, and runs another workflow after the restart.
`--local-native` exercises the process with ephemeral trust in a disposable
workspace. Release admission uses the signed product catalog and qualification for
the exact Suite build. [Product delivery](https://github.com/Aixand/aixand-suite/blob/main/docs/development/releases/products.md)
