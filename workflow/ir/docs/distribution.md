# Independent IR and Runner distribution

IR's model, reference executor, verifier, CLI, authoring, frontend, Sentinel client and optional SDK adapter
have their own versioned Cargo package boundary. Core/executor/verifier use no
Suite process, Carrier SDK or Python runtime. The optional adapter still delegates
existing SDK operations to `aixand-suite-python`; its runtime requirements are explicit.
Internal dependencies carry versions as well as local development paths.
The CLI and Runner share the Sentinel transport crate.

The source distribution preserves the complete workspace, schemas, catalogs,
examples and test fixtures. The authoring crate embeds its own copies of the shared example JSON files.
When changing a bundled example, update the matching file in
`crates/aixand-ir-authoring/assets/` and run `python3 -m unittest discover -s scripts`.
The package test compares both copies byte for byte.
Registry publication of individual crates is a separate release action; the local
artifact workflow does not assert that unpublished packages exist on crates.io.

```sh
python3 scripts/package.py package --output /tmp/aixand-ir-release
python3 scripts/package.py verify /tmp/aixand-ir-release
python3 scripts/package.py verify /tmp/aixand-ir-release --check --target-dir /absolute/build-cache
```

The verifier checks the archive checksum, every file checksum, duplicate/path/link
entries and the embedded manifest before compilation. `--check` extracts into an
independent temporary directory and runs offline core, executor and verifier tests.
The configured Cargo dependency cache/toolchain must already be available.
No provider, Suite service, Carrier process or model call is needed.

To qualify Runner outside the Suite checkout, package the canonical Runner source and supply the pinned Undercurrent source tarball for the build check.

```sh
python3 scripts/package.py package --output /tmp/aixand-runtime-release --runner-source ../runner
python3 scripts/package.py verify /tmp/aixand-runtime-release --check \
  --undercurrent-archive /absolute/path/to/pinned-undercurrent.tar.gz \
  --target-dir /absolute/build-cache
```

The artifact contains `ir/`, `runner/` and the repository's Runner build input pins.
Build verification restores the checkout layout in a temporary directory, with the
checksum-verified Undercurrent source adjacent to the workspace. Cargo manifests
and lockfiles retain their existing paths and identities. Verification also runs the
Runner native tests and checks its license inventory against the pinned inputs.
Independent applications can use the extracted versioned IR packages or the
existing `aixand_conductor` and `carrier` clients directly.

Artifacts are deterministic for identical source bytes, executable flags and
package versions. Output directories must be unused; no existing release or user
installation is overwritten. Publishing, upgrading and restarting installed
services remain explicit deployment operations.
