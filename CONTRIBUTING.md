# Build and verify controller-runtime-blood

Run commands from the repository root. Start with [the first controller](examples/minimal/)
and the [package map](pkg/). The [operator guides](docs/) cover the larger APIs.

## Toolchain

| Component | Version or purpose |
| --- | --- |
| Blood | 0.0.25, installed under `.tools/` by `make setup-blood` |
| Host | Apple Silicon macOS, Linux x86-64 or Linux ARM64 |
| Native tools | Make, Clang 16+, a linker, tar, curl, patch, sha256sum or shasum |
| Go | 1.26+ for the reference, conformance harness and live comparisons |
| Python | 3.9+ for release checks and benchmark reports, standard library only |
| Local control plane | Kubernetes 1.37.0 and etcd, installed by `make setup-envtest` |
| Container build | Zig for the optional static Linux image targets |

The first setup downloads pinned archives. Supply absolute paths to local
archives to reuse an offline cache. The installers verify the same checksums.

- `BLOOD_COMPILER_ARCHIVE` selects the matching platform's compiler and standard library.
- `BLOOD_SOURCE_ARCHIVE` selects the v0.0.25 source archive for the transport libraries.
- `ENVTEST_ARCHIVE` selects the matching Kubernetes test assets.

The optional [comparison harness](test/) uses its own [Go module](test/go.mod)
and [checksums](test/go.sum). Populate the Go module cache first for offline
comparisons. The Blood build, native tests and SDK need no Go installation.
The runtime never invokes an external HTTP client. The setup scripts use
curl only to fetch missing build inputs.

## Development loop

```sh
make test-minimal
make build
make verify-blood
```

`make build` type-checks the workspace and produces the controller host,
examples, CRD generator, test supervisor and certificate utility in `.build/`.
`make lint` checks Blood warnings. Advice is informational.
`make verify-blood` also runs the native tests, checks generated bindings,
builds the standalone Greeting project, creates both archives and compiles
the extracted SDK offline. It checks local documentation links.

For changes to shared behavior, add the comparison suite.

```sh
make verify
make test-race
make verify-live
```

`make test-contract` runs the same conformance cases on the Go reference and
the Blood host. It checks every test name, repeat count and skip.
For a public SDK behavior such as a cache lookup or typed write, use
`make test-sdk-contract`. It builds the [Blood client fixture](test/bloodclient/)
and runs the Go reference and all SDK comparisons in one test binary.
`make verify` adds the complete test suite, Go vet, module and dependency checks.
`make test-race` checks the Go reference and shared cases, including
child processes that are expected to fail. The [testing guide](docs/testing.md)
lists focused targets and standalone commands for shells that restrict
loopback sockets within Make.

Test against local fixtures only. `make verify-live` starts disposable
control planes. It never needs a personal kubeconfig. Never put lab tokens,
private keys, generated issuer directories or real customer resources in
fixtures. See the [native launcher](docs/envtest.md) for its trust model.

## Reclaim local build space

After the builds and tests finish, inspect the project directories and
remove generated binaries, image archives, benchmark logs and local caches.

```sh
du -sh .build .tools dist
make clean
```

The clean target preserves offline downloads, the installed compiler and
dependencies under `.tools/`, published measurements under `benchmarks/`,
the release archives in `dist/` and unrelated files in `.build/`. It leaves
shared compiler caches outside the checkout alone. To see the Go cache
locations, run `go env GOCACHE GOMODCACHE`. Blood can report candidate
cache removals with `.tools/blood/blood cache prune --dry-run`.

To keep a long Go comparison run’s build cache inside the checkout,
set `GOCACHE` for that run. Use the same setting for subsequent test
commands to reuse the compiled packages. The first run starts cold.

```sh
GOCACHE="$PWD/.build/gocache" make verify
GOCACHE="$PWD/.build/gocache" make verify-live
make clean
```

This removes the project cache along with the other generated outputs.
It leaves the shared Go build cache and downloaded modules in place.

## Change a behavior

1. Identify the upstream version and observable behavior being compared.
   Keep the Go reference and the actual upstream comparison distinct.
2. Update `test/reference/` and run the new black-box test against it first.
3. Implement the Blood change under `pkg/` and run the same case unchanged.
   Keep example-specific policy out of the reusable runtime.
4. Add a native unit test or a local API server comparison where needed.
   Preserve test names, expected requests and failure behavior across hosts.
5. Update [the checklist](COMPATIBILITY.md) and link the evidence. Flag
   partial support and intentional differences. Run `make gaps` to review.

For a new SDK comparison, keep the upstream test in an ordinary
`*_test.go` file in `test/reference/`. Put the Blood adapter invocation
in a tagged `*_contract_test.go` file next to it and add its build tag to
`SDK_TEST_TAGS` in the [Makefile](Makefile). Both sides should use the
same fixture and assertions. The [runner](scripts/test-contract.py) checks
that Go selected every contract file, then rejects skipped and duplicate
cases. `make test-integration-race` uses the same tags under the Go race
detector.

The [agent instructions](AGENTS.md) describe the same workflow with native
Codex subagents. Do not edit generated Blood projections by hand. Reproduce
them using `make test-crdgen` and the [generation guide](docs/generation.md).

When upgrading the pinned Go module, run `make check-upstream-packages`
after populating the module cache. It compares the [package guide](docs/upstream-packages.md)
with public imports, including subpackages. Review each new API against
the [behavior checklist](COMPATIBILITY.md) separately.

## Prepare a source release

Run `make verify`, `make test-race` and `make verify-live`. Run `make test-images`
for the optional container example. Benchmark on an otherwise idle machine
with `make bench-report` and `make bench-live`. Inspect the machine details,
raw runs and spread, then rerun `make test-package` to include the new reports.
In a Git checkout, stage the files you intend to publish and review
`git diff --cached` before running the final check.

```sh
make test-package
make check-release
(cd dist && shasum -a 256 -c SHA256SUMS)
```

The [packager](scripts/release.py) builds a source archive and an offline
SDK with sorted entries, normalized permissions and fixed timestamps. It
also works before Git initialization. It reads the working tree, so review
untracked source files as well as tracked changes. Generated output stays
in `dist/`. Both archives include the [Apache License 2.0](LICENSE)
and [dependency notices](THIRD_PARTY_NOTICES.md).
The optional [`make check-release`](scripts/check-release.py) rebuilds the
two archives in memory and compares them with `dist/`. It also checks
that each source archive entry matches the exact path, contents and
executable permissions in the Git index. A missing file, an untracked
source file included by the packager or an unstaged edit to a packaged
file will fail the check. It requires a Git checkout and never stages
or publishes anything.

The repository path is `github.com/jmprusi/controller-runtime-blood`.
The root [Blood workspace](workspace.blood) defines the runtime and tools.
Keep Go reference and comparison code under [test/](test/), whose
module is `github.com/jmprusi/controller-runtime-blood/test`.
