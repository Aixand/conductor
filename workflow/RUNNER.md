# Runner source and qualification

Conductor's `workflow/runner` is the canonical Runner source. It retains the Rust service, Python client, installer, developer tooling, licenses, and test fixtures from Suite. Suite keeps a consumer snapshot at `workflow/runner`. The existing Rust package and installed `runner` command identify the same product.

Cargo resolves Workflow IR from `workflow/ir` and the Windows IPC adapter from the adjacent Undercurrent workspace. The [build input lock](../scripts/runtime/dependencies.lock.json) records the Undercurrent source archive and the two Python dependency wheels used by the product builder. A development checkout can use its sibling Undercurrent source. For a clean checkout layout, place the verified source at the expected sibling path or use an isolated source qualification directory.

```sh
cargo build --locked --manifest-path workflow/runner/Cargo.toml
python3 -B scripts/runtime/dependencies.py --output /absolute/path/to/new/undercurrent
```

The second command prepares the pinned platform source in a new directory. It also accepts `--archive` to use an existing copy of the pinned tarball. For source verification, use an already cached Cargo toolchain and dependencies.

```sh
python3 -B workflow/ir/scripts/package.py package \
  --runner-source workflow/runner --output /absolute/path/to/new/runtime-source
python3 -B workflow/ir/scripts/package.py verify /absolute/path/to/new/runtime-source \
  --check --undercurrent-archive /absolute/path/to/pinned-undercurrent.tar.gz
```

The combined archive records SHA-256 for each file. The verifier recreates the checkout layout in a scratch directory, runs the Rust suites, and checks Runner's license inventory against the pinned inputs. The product installer uses the existing Runner developer commands. For a Linux x86-64 candidate, from `workflow/runner` run the following commands against fresh scratch paths.

```sh
./dev.sh package --product runner --target linux-x86_64-gnu --output /absolute/path/to/new/runner-product
./dev.sh verify --artifact /absolute/path/to/new/runner-product --install
```

Installed verification runs the native executable and the installed Python client against a temporary service home. Use the [platform and activation instructions](runner/docs/installation.md) for other targets and product lifecycle operations. Existing job homes remain the operator's selected paths. Qualify an upgrade against a copy of an existing workspace using the [Runner upgrade checks](RUNNER_UPGRADE.md).
