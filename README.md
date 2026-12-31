# controller-runtime-blood

A native Kubernetes controller runtime for [Blood](https://github.com/anomalyco/blood).
Write a reconciler, register the resources it watches and let the manager
schedule work. The client handles discovery, TLS and watch streams in process.

Use [`ctrl`](pkg/ctrl/) to configure a cluster and start a manager.
[`controller_runtime`](pkg/) supplies the Kubernetes client, cache,
reconciliation loop and webhooks. The [operators](examples/) and [tools](cmd/)
use the same Blood packages. Build an operator offline with the [SDK](docs/SDK.md).
Running it requires neither Go nor curl. The [Go reference and tests](test/)
live in their own module.

**Experimental. Use disposable clusters and credentials.** The pinned
[TLS implementation](https://github.com/anomalyco/blood/blob/v0.0.25/pkg/tls/README.md)
is pre-alpha and unaudited. This project targets behavioral compatibility
with Kubernetes controller-runtime. It has its own Blood API.

[Packages](pkg/) · [Operator guides](docs/) · [Port from Go](docs/porting.md) · [Compatibility checklist](COMPATIBILITY.md) · [Benchmarks](BENCHMARKS.md) · [Contributing](CONTRIBUTING.md)

## Run your first controller test

Use macOS on Apple Silicon or Linux on x86-64 or ARM64. Install Make, Clang
16 or newer, curl, tar, patch and a SHA-256 utility. The initial setup
verifies and installs Blood 0.0.25 and its libraries under `.tools/`.

From a checkout of `github.com/jmprusi/controller-runtime-blood`, run

```sh
make test-minimal
```

The [minimal controller](examples/minimal/src/main.blood) sets an annotation
on selected ConfigMaps. Its [offline test](examples/minimal/src/main_test.blood)
checks the patch and verifies that the next reconciliation performs no write.
No kubeconfig or Kubernetes cluster is needed.

The [`MarkReady` reconciler](examples/minimal/src/main.blood) patches a
ConfigMap only if its ready annotation is missing or stale. Register it
for continuous reconciliation with a lab kubeconfig.

```blood
let cluster = ctrl.Config.kubeconfig(controller_runtime.Kubeconfig { path: "lab.kubeconfig" })
let manager = ctrl.new_manager(ctrl.Options { mode: .Watch })?
let maps = controller_runtime.Resource { version: "v1", kind: "ConfigMap", ns: "dev" }
let builder = cluster.controller(manager, maps, ctrl.ControllerOptions {
    name: "mark-ready", labels: "demo.example/enabled=true",
})
builder.complete(mut manager, controller_runtime.OperatorController {})?
provide { MarkReady } { controller_runtime.Manager.serve_operators(move manager, "0")? }
```

For a CRD, start with the [Greeting operator](examples/greeting/). It covers
finalizers, an owned ConfigMap, status conditions, drift and leader election.
To create a separate editable workspace, run `make setup-blood` followed by
`./scripts/new-operator.sh ./my-operator`.

## Build and share

These commands use the [Blood workspace](workspace.blood). The package
and verification steps also need Python 3.9 or newer.

| Command | Result |
| --- | --- |
| `make` | Build the native tools, examples and sample controller in `.build/` |
| `make controller-lab` | Build the [Blood conformance host](cmd/controller-lab/) in `.build/controller-lab` |
| `make clean` | Remove local binaries, benchmark logs and project-local compiler caches while keeping offline inputs and `dist/` |
| `make test-unit` | Run the Blood tests |
| `make verify-blood` | Build, lint, test, check generated bindings and docs, then verify both archives |
| `make test-package` | Reproduce the archive checksums and compile the extracted SDK offline |
| `make test-live-blood` | Run the [native launcher](docs/envtest.md) with disposable Kubernetes and etcd binaries |

The SDK contains five packages, pinned dependencies and the minimal example.
The source archive adds development tools, comparisons and reports.

| Output in `dist/` | Use |
| --- | --- |
| `controller-runtime-blood-sdk.tar.gz` | [Start an operator offline](docs/SDK.md) |
| `controller-runtime-blood-source.tar.gz` | [Build and contribute](CONTRIBUTING.md) |
| `SHA256SUMS` | Verify both archives |

## Compatibility

The project tests against **controller-runtime v0.25.3**, **client-go v0.37.4**
and a disposable **Kubernetes 1.37.0** API server with etcd.

- [x] **4,646 shared cases passed on each host** with the same test names and no skips. The [Go reference](test/reference/) has its own queue and dispatcher. [Upstream comparisons](test/integration/) run separately.
- [x] Generic and typed clients, CRDs, server-side apply, status and scale, shared caches, indexes, [concurrent queues](docs/controllers.md#concurrent-request-queues), leader election, probes, [application metrics](docs/observability.md#export-application-metrics) and [webhooks](docs/webhooks.md), including [TokenReview](docs/webhooks.md#review-bearer-tokens).
- [x] [Protobuf reads and watches](docs/client.md#prefer-protobuf-for-built-in-reads) for built-ins and metadata projections, including custom resource metadata. Enable [binary creates and updates](docs/client.md#send-protobuf-creates-and-updates) and [create-only requests](docs/client.md#send-create-only-requests) with `protobuf_writes`. [CRDs and APIService objects](docs/client.md#read-api-registrations) can use protobuf. Full custom resource instances use JSON. The [wire tests](test/wirecontract/) cover 324 registered Kubernetes types.
- [x] Generated bindings type-checked for 72 top-level built-in resources and 42 named JSON subresources. Live operations cover a subset of those types.
- [ ] Full upstream parity remains open. Examples include arbitrary cache and client constructors, recovery from native traps, complete Kubernetes codecs, and streaming exec, attach and port-forward transports.

See the [feature-by-feature checklist and test evidence](COMPATIBILITY.md).
Run `make gaps` to list the remaining work. For comparisons, install Go
1.26+ and run `make test` for the shared contract or `make verify-live`
for the local API server suites. See the [test guide](test/).

## Benchmarks

The [live comparison](benchmarks/LIVE.md) runs the same 100-Greeting
workload against Kubernetes over HTTP/2 and TLS. Each value is the median
of 11 measured processes. Ratios divide Go by Blood. The Go executable
is stripped. CPU and memory exclude the control plane.

<!-- live-benchmark:start -->
| Measurement | Upstream Go | Blood | Go ÷ Blood |
| --- | ---: | ---: | ---: |
| Startup to Ready (ms) | 372.92 | 161.81 | **2.30×** |
| 100 updates to Ready (ms) | 116.51 | 118.72 | **0.98×** |
| Process CPU time (ms) | 376.88 | 144.91 | **2.60×** |
| Peak memory (MiB) | 36.94 | 10.58 | **3.49×** |
| Executable size (MiB) | 29.39 | 5.00 | **5.88×** |

The middle 80% of update times overlap. Treat the update ratio as an estimate for this run.
<!-- live-benchmark:end -->

[Live chart](benchmarks/live.svg) · [Raw runs](benchmarks/live.csv) · [Go reference vs Blood at up to 10,000 objects](BENCHMARKS.md)

Run `make check-benchmarks` to verify the charts and ratios from the
published measurements with Python 3.9+. To collect fresh data with Go,
run `make bench-live` for Kubernetes or `make bench-report` for the
[16 fixture workloads](benchmarks/controller.csv).

## License

This project is licensed under the [Apache License 2.0](LICENSE).
The bundled Blood libraries retain their MIT license. See the
[third-party notices](THIRD_PARTY_NOTICES.md).
