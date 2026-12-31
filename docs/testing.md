# Testing and compatibility

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

## Verification snapshot

On December 31, 2026 the following groups passed locally on macOS arm64
with Blood 0.0.25, Go 1.27.5, controller-runtime v0.25.3 and client-go v0.37.4.
The control-plane tests used Kubernetes 1.37.0 and etcd.

| Check | Result | What the check covers |
| --- | ---: | --- |
| [Shared contract](../test/conformance/) | 4,884 per host | Identical names and expectations for the Go reference and Blood, zero skips |
| Blood workspace | 1,132 | Native tests with the verdict cache disabled |
| [Isolated queue package](../pkg/workqueue/) | 71 | Queue tests rerun with no client or transport packages present |
| [Extracted SDK](../scripts/test-package.sh) | 288 | Offline application, manager configuration, field validation, admission targets, typed workers, test fixture and protobuf checks |
| [Go reference](../test/reference/) | 839 | Reference behavior and SDK comparisons for typed operations, caches, queues, admission, validation, warnings, client pools and protobuf bindings |
| [Standalone queues](../scripts/test-contract.py) | 304 per side | Subset of the shared contract run through the Go reference and the Blood example entry points |
| [Direct comparisons](../test/integration/parity_test.go) | 52 | Paired host behavior, including the 4,608-input matrix |
| Examples and offline integration | 378 | Controllers, concurrent workqueues, client fakes, watch streams and certificate tooling |
| Full local API server run | 613 | 608 Kubernetes cases including 50 protobuf checks, plus two queue checks, two admission log checks and a certificate check |
| [Protobuf wire comparisons](../test/wirecontract/) | 648 in each direction | Encode and decode empty and populated examples of each of 324 external Kubernetes types |
| [Blood test launcher](../test/integration/native_envtest_test.go) | 14 | Startup, named user RBAC, timeout, failure cleanup and a native operator on a local cluster |
| [Exported Greeting workspace](../scripts/test-standalone.sh) | 31 | Offline reconciliation and independent application build |
| [Linux image checks](../scripts/build-operator-image.sh) | 2 | Static amd64 and arm64 binaries and image archive structure |

Counts exclude parent test groups. Some groups exercise the same behavior,
so do not add them together. The Go race detector covered the Go reference
and test harness. It cannot instrument Blood. Image inspection does not run
a container. See [compatibility](../COMPATIBILITY.md) for individual features
and [live measurements](../benchmarks/LIVE.md) for process costs.

## Scope relative to upstream

The Go reference uses the upstream reconciler interface and client libraries.
Its dispatcher, queue and informer implementation are local. The Blood
port implements the same project contract. Separately, `make test-envtest`
runs an [independent upstream controller-runtime manager](../test/integration/upstream_greeting.go)
through the same [Greeting lifecycle](../test/integration/envtest_test.go) as the
two hosts and the standalone Blood operator. This checks real Kubernetes
behavior, including status subresources, RBAC and optimistic writes.
Separate SDK checks compare specific libraries directly, including
[read-only cache projections](../test/integration/envtest_cache_projection_test.go)
and [a cache that outlives a manager](../test/integration/envtest_scoped_cache_test.go).
The [two-namespace test](../test/integration/envtest_namespaces_test.go) uses the
upstream `DefaultNamespaces` cache option and denies cluster-wide reads.
The [scoped filter test](../test/integration/envtest_namespace_filters_test.go)
compares `ByObject.Namespaces` and managed-field removal. It checks which
objects the controllers write as labels enter and leave each selected set.
The [upstream rollout controller](../test/integration/envtest_upstream_rollout_test.go)
uses three independent reverse indexes and a metadata-only ConfigMap
informer. The tests compare observable results under the same permissions.
Upstream uses its own queue and watch lifecycles. Further comparisons
exercise [cross-version owners](../test/integration/envtest_owner_versions_test.go),
[explicit adoption](../test/integration/envtest_owner_reference_test.go),
[controller and ordinary owners](../test/integration/envtest_cluster_owner_test.go),
[create, patch and update](../test/integration/envtest_create_patch_test.go),
[server-side apply](../test/integration/envtest_apply_test.go),
[typed creates](../test/integration/envtest_typed_create_test.go),
[typed optimistic edits](../test/integration/envtest_typed_merge_test.go),
[application keys and concurrent updates](../test/integration/envtest_stream_test.go),
[manager-owned typed routes](../test/integration/envtest_managed_typed_test.go),
[shared request queues](../test/integration/envtest_request_map_test.go),
[protobuf on status and scale](../test/integration/envtest_protobuf_subresource_test.go),
[a runtime mapping for a CRD's Scale](../test/integration/envtest_protobuf_binding_test.go),
[finalization, approval and Pod subresources](../test/integration/envtest_protobuf_parent_test.go),
[admission of Scale changes on Deployments](../test/integration/envtest_admission_target_test.go),
[CRD and APIService discovery and reads](../test/integration/envtest_protobuf_registration_test.go),
[PATCH and apply responses](../test/integration/envtest_protobuf_patch_test.go),
[per-attempt deadlines](../test/integration/envtest_timeout_test.go),
[warm standby takeover](../test/integration/envtest_warmup_test.go),
[cache and live reads](../test/integration/envtest_read_through_test.go),
[limited cache reads across namespaces](../test/integration/envtest_cache_limit_test.go),
[Pod logs](../test/integration/envtest_pod_logs_test.go),
[client identity, reconnection and Lease release](../test/integration/envtest_client_certificate_test.go),
[credential renewal across live watches](../test/integration/envtest_client_reload_test.go),
[Prometheus results and duration buckets](../test/integration/envtest_metrics_test.go),
[queue metrics and dispatch order](../test/integration/envtest_queue_metrics_test.go),
[webhook counters and latency](../test/integration/envtest_webhook_metrics_test.go),
[HTTP/2 through a prefixed TLS gateway](../test/integration/envtest_kubeconfig_server_test.go),
[ConfigMap volume mapping](../test/integration/envtest_podnode_test.go) and
[cluster-scoped collections with a merged kubeconfig](../test/integration/envtest_merged_collection_test.go).

The implementation has a smaller API surface than upstream controller-runtime.
The following gaps still matter for operators.

| Area | Work remaining for broader compatibility |
| --- | --- |
| [Kubernetes client](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/client) | Arbitrary request and response rewriting, full codec selection and automatic type registration |
| [Reconciliation](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/reconcile) | Recovery from native traps and unbounded per-request context values |
| [Watches](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/builder) and [cache](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/cache) | Third-party informer constructors, rebinding a running informer and transparent live bypass with arbitrary projections |
| [Manager](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/manager) | Separate cache lifetimes, cluster constructors and the full upstream metric set |
| [Webhooks](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/webhook) | Streaming handlers, more TLS options and automatic certificate lifecycle management |

## Run the suite

Run `make verify-blood` to check the native workspace, generated bindings,
standalone example, documentation and packages without Go. Use `make test-live-blood` to add the minimal operator and a two-version CRD on a
disposable API server. The [comparison harness](../test/) is separate.

Run `make test` with Go 1.26 or newer, Python 3.9 or newer, Make and a native linker.
On macOS keep cgo enabled for the Go reference and upstream tests. The
Prometheus client uses it to read resident memory. Blood reads CPU and
memory through its own standard library.
The first build uses curl, tar, patch and a SHA-256 utility to install the pinned
[Blood 0.0.25 compiler](../scripts/setup-blood.sh) and the matching
[native TLS, HTTP, YAML and protobuf sources](../scripts/setup-packages.sh) under `.tools/`. Both archives
are checksum verified. The [TLS extension](../scripts/blood-tls-client/README.md)
is applied to a separate copy of the verified sources. Set `BLOOD_COMPILER_ARCHIVE` for the compiler or `BLOOD_SOURCE_ARCHIVE` to an existing v0.0.25
source tarball to reuse it for package setup. The compiler installer covers
Apple Silicon macOS and Linux on x86-64 or ARM64. Neither controller
nor client needs curl at runtime.

| Command | What it runs |
| --- | --- |
| `make test-minimal` | Build the minimal operator and run the offline starter tests |
| `make clean` | Remove local build outputs and project compiler caches after testing. Keep offline inputs, `dist/` and unrelated files. |
| `make verify-blood` | Check the Blood project and both distributions with no Go toolchain |
| `make test-live-blood` | Start Kubernetes with the native launcher and verify the resulting writes |
| `make lint` | Check the Blood workspace for warnings |
| `make test-package` | Compare archive checksums across builds and compile the extracted SDK offline |
| `make check-release` | Recheck both archives and compare the source archive with the staged Git tree, including file modes |
| `make test-sdk-contract` | Compile the reference and all SDK adapters together, check Go included every contract file, then reject skips or duplicate test names |
| `make test-go` | Build and test the Go reference |
| `make test-race` | Check Go and the shared suite for races, including subprocesses expected to fail |
| `make test-integration-race` | Rebuild the test hosts, then run Go reference, offline and paired integration cases with the race detector |
| `make test-blood` | Build and test the Blood port |
| `make test-request-map` | Verify direct secondary-to-key mapping through deletion, retargeting and relist |
| `make test-requests` | Reconcile by key across deletion, relist, replacement and retry, including event filters, concurrent queues and injected keys |
| `make test-checks` | Check named health and readiness endpoints, verbose results and election |
| `make test-field-paths` | Exercise nested arrays and qualified metadata keys in indexes and mappings |
| `make test-metadata` | Check partial metadata for clients, keyed roots, mapped, owned and dynamic sources |
| `make test-list` | Check snapshot paging, retries and recovery from expired continuations |
| `make test-rollout` | Exercise multi-kind controllers, dynamic subscriptions and Pod template changes |
| `make test-scope` | Check selected namespaces, all-namespace roots and explicit cross-scope event mapping |
| `make test-runnables` | Check background tasks, standby behavior, failure and cancellation |
| `make test-timeout` | Interrupt stalled reconciles and verify other keys, watches, retries and metrics |
| `make test-controller-defaults` | Check controller, kind and manager worker counts and per-attempt timeout inheritance |
| `make test-queue` | Compare manager queue behavior, including concurrent request and snapshot workers, coalescing and UID checks |
| `make test-typed-queue` | Compare object queues, typed factories, concurrent priority, worker shutdown, retries and source backpressure |
| `make test-provided-watch` | Supply typed and direct watch events over a channel and check cancellation and terminal errors |
| `make test-provided-logs` | Supply binary Pod logs, check bounded output, filtering and cancellation |
| `make test-application-metrics` | Compare application counters, gauges and histograms with the Go Prometheus client |
| `make test-stream` | Exercise the standalone channel controller, validation and HTTP/2 session reuse |
| `make test-protobuf` | Compare the registry, encoder, decoder, framed watch events and explicit subresource bindings against the Kubernetes serializers |
| `make test-typed-create` | Check creation, generated names and typed response handling in Go and Blood |
| `make test-typed-merge` | Compare the Go and Blood typed client helpers on the same Deployment edits |
| `make test-requeue` | Check rate-limited polling, label readiness, deletion and cancellation |
| `make test-scheduling` | Check per-controller rate limits, requeue priority, retries and queue coalescing |
| `make test-mixed` | Run keyed, object and annotation policies under a single manager |
| `make test-resync` | Check inherited cache periods, explicit primary and secondary periods, predicates, delayed work and concurrent request and snapshot queues |
| `make test-transform` | Check managed-field removal, status projection, custom transforms and cache isolation |
| `make bench-transform` | Measure the effect on memory and CPU with 5,000 ConfigMaps |
| `make test-images` | Build and inspect both Linux operator image archives without a daemon |
| `make test-offline` | Test the Blood application with scripted and in-memory clients and no API server |
| `make test-fake` | Exercise the same offline lifecycle with upstream Go and the Blood fake store |
| `make test-crdgen` | Verify generated read and apply types, run a generated fake and compile a cluster-scoped CRD in a standalone workspace |
| `make test-builtins` | Compare OpenAPI downloads with client-go, type-check built-in bindings and verify generated apply against a local API server |
| `make test-typed-update` | Check guarded parent and status PUTs and scoped write transforms offline and on a local API server |
| `make test-owns` | Check controller references, multi-level routing and explicit owner versions |
| `make test-cache-sync` | Check per-controller deadlines for initial snapshots and shared watches |
| `make test-watch-filter` | Check secondary event predicates, retargeting and deletes inferred on relist |
| `make test-patch-status` | Check optimistic object and status writes, conflicts and server responses |
| `make test-consistency` | Run the delayed-watch, concurrent write and cache confirmation cases against both hosts |
| `make test-finalizers` | Compare named cleanup, partial success and retry behavior with the upstream finalizer registry |
| `make test-operator` | Exercise finalizers, child ownership, conditions, status conflicts, election and recovery on both hosts |
| `make test-greeting` | Build and test the standalone Blood operator and check an offline export |
| `make test-kubeconfig` | Check explicit kubeconfigs, impersonation, proxy tunnels, client certificates and watch rotation |
| `make test-managed-client` | Compare worker defaults, dry-run patches and operation hooks with an upstream manager and a disposable API server |
| `make test-attached-client` | Compare access to an application-owned client on two loopback APIs, including conflict retries and use after shutdown |
| `make test-cluster-links` | Exercise linked registrations, attached client pools and independently owned caches against two local API servers |
| `make test-http2` | Require negotiated HTTP/2 for discovery, bounded transfers, watch streams, Pod logs and manager operations |
| `make test-example-queues` | Compare standalone `requests` and `stream assignments` with the Go reference. Manager-only cases still run through `controller-lab`. |
| `make test-assignments` | Check shared-cache projection, typed priority ordering, worker conflicts and shutdown |
| `make test-leader-metrics` | Check the leader gauge in standby and after acquisition |
| `make test-snapshot` | Check duplicate revisions, paging and expiry in one-shot cached runs |
| `make test-metrics` | Compare process CPU and resident memory, REST calls, controller results, queue metrics and webhook telemetry on both hosts |
| `make test-webhook-metrics` | Check registered routes, HTTP codes, in-flight requests and serving certificate reads |
| `make test-workqueue-metrics` | Check priority and aggregate depth, concurrent FIFO and priority drivers, worker timing and retries |
| `make test-logs` | Check Pod logs, follow streams, per-key and per-controller logging plans and watch recovery records |
| `make test-auth` | Exercise explicit kubeconfig selection, certificates, in-cluster credentials and projected token rotation |
| `make test-client-cert` | Verify TLS client authentication, key and certificate errors, renewal and identity selection |
| `make test-webhook-client-auth` | Require client certificates on standalone and cohosted webhooks |
| `make test-admission-target` | Compare strict admission routing on Deployment scale updates with the upstream webhook |
| `make test-warning-callback` | Compare synchronous delivery of API warnings and nested handler scopes with client-go |
| `make test-api-warnings` | Check manager subscriptions and compare plain and RFC 2047 response warnings over HTTP/1.1 and HTTP/2 |
| `make test-field-validation` | Compare field-validation query parameters on live loopback HTTP requests with the upstream client |
| `make test-token-review` | Exercise the TokenReview handler with synthetic credentials and compare the responses to upstream |
| `make test-webhook-tools` | Check HTTP context, routing, custom replies, started checks, warnings and audit annotations |
| `make test-metrics-tls` | Check HTTPS metrics, client certificates, reload counters, failed rotations and delegated scrape permissions |
| `make test-certwatcher` | Compare callback delivery, failed replacements and cancellation with the Go watcher. Verify the served leaf over TLS on loopback. |
| `make test-metrics-policy` | Compare application filters on metrics and diagnostic routes with a Go metrics server |
| `make test-webhook` | Test admission, conversion, Service identity, Secret rotation, standby and shutdown over native TLS |
| `make test-webhookcert` | Verify offline certificate issuance, permissions, expiry and Service DNS names |
| `make test-selectors` | Check manager, kind and namespace defaults, server filters, per-controller notifications and local cache selectors |
| `make test-package` | Rebuild both archives and compile the extracted SDK without fetching dependencies |
| `make test-native-envtest` | Run a Blood-managed control plane with inline and file-based CRDs, admission webhooks and shutdown checks |
| `make test-envtest` | Start disposable local kube-apiserver and etcd processes for the upstream and project tests |
| `make test-envtest-race` | Run the same inventory with the Go race detector enabled in the harness and upstream manager |
| `make bench-scale` | Stress one dynamic dependency with 10,000 waiting roots |
| `make test-client` | Run the discovery, resource, watch and TLS cases on both binaries |
| `make test-manager` | Check controller isolation, discovery, owner routing, probes, shutdown, election, metrics and Events on both binaries |
| `make test-dynamic` | Check on-demand discovery, combined name and field subscriptions, index updates, readiness and eviction |
| `make test-reflector-recovery` | Compare error callbacks, list retries and watch recovery against the upstream informer |
| `make test-static-mapper` | Use a fixed set of resource mappings with discovery blocked. Exercise an irregular plural, cluster-scoped reads and a status conflict. |
| `make test-scoped-cache` | Check standalone cache startup, indexing, recovery after an expired watch and shutdown without a controller |
| `make test-cache-projection` | Compare read-only projections with upstream cached Get and List across two namespaces, including indexed queries and limits |
| `make test-reader` | Check cached lookups, computed indexes, on-demand reads and explicit live bypass |
| `make test-sources` | Check channel fan-out, cache listeners, external startup barriers and manager context values against the Go and Blood APIs |
| `make test-informers` | Test shared sources, independent queues, indexed event mapping and watch recovery |
| `make test-results` | Check scheduled verification, backoff, terminal errors and shutdown with pending timers |
| `make test-warmup` | Check standby source sync, changes before takeover, election gates and cleanup |
| `make test-fake-election` | Compare a controllable in-memory election lock with the upstream fake and check blocked acquisition and renewal |
| `make test-election` | Check Lease acquisition, renewal, loss, release after a shutdown timeout and handoff between replicas |
| `make test-observability` | Check manager warning codes, Prometheus metrics, Event contents and slow or unavailable Event receivers |
| `make test-reconcile` | Check the discovered controller path in both languages and run the Blood unit tests |
| `make test-podnode` | Build and run the standalone Blood Pod controller against a local fixture |
| `make test-unit` | Run the Blood unit tests |
| `make test` | Run the unit tests, shared fixtures and direct parity comparison |
| `make test-contract` | Run the shared suite on both hosts and check identical test names, run counts and zero skips |
| `make test-controllers` | Check controller selection, shared watches and combined patches |
| `make test-parity` | Compare 4,608 combinations, check eight controllers running together and test leader handoff |
| `make bench` | [Compare CPU time, peak RSS, binary size and elapsed time](../BENCHMARKS.md) on macOS or Linux |
| `make test-watch` | Run just the watch scenarios against both binaries |
| `make test-streaming` | Verify collection versions, initial events, cache startup, stream continuation and fallback |
| `make bench-live` | Compare upstream Go and the Blood operator on a disposable Kubernetes API server, then write [measurements and a graph](../benchmarks/LIVE.md) |
| `make bench-report` | Regenerate the Go and Blood tables and chart from a fresh run |
| `make test-queue` | Check worker limits, deduplication, priority and retry timing with built-in and concurrent queues |
| `make test-cache` | Check cached reads, event filtering and conflict recovery in both binaries |

The suite starts loopback HTTP and HTTPS fixtures on ephemeral ports with
temporary certificates and fake credentials. It needs no cluster or
kubeconfig. To check a different binary with the same contract,
run `CONTROLLER=/absolute/path/to/binary go test -C test -count=1 -v ./conformance`.

If a restricted shell blocks loopback sockets for children of Make but
permits standalone `go test`, build with `make build reference bloodclient standalone`.
From the project root, run each command separately.

```sh
go test -C test -count=1 -race -tags=typedcreate,typedmerge,typedqueue ./reference
go test -C test -count=1 -race -exec "env CONTROLLER=$PWD/.build/reference" ./conformance
go test -C test -count=1 -race -exec "env CONTROLLER=$PWD/.build/controller-lab" ./conformance
go test -C test -count=1 -race -tags=parity,podnode,greeting,webhookcert,offline,typedqueue,stream ./integration
make test-unit test-crdgen test-package
```

These commands exercise the project fixtures. The Go reference built by
`make reference` is a regular executable. Use `make test-race` for the separate
race-instrumented reference and child process report checks.

`make test-envtest` is separate from the loopback fixtures. Its
[installer](../scripts/setup-envtest.sh) verifies a pinned Kubernetes 1.37.0
envtest archive. Set `ENVTEST_ARCHIVE` to an existing matching archive to
avoid downloading it. The suite disables existing-cluster mode, binds to
loopback and creates temporary service accounts and RBAC. It also checks
[Go/Blood Lease handoff](../test/integration/envtest_election_test.go),
[namespace isolation](../test/integration/envtest_namespaces_test.go) and
[client operations](../test/integration/envtest_client_test.go), including
[protobuf writes](../test/integration/envtest_protobuf_write_test.go) and
[watch recovery](../test/integration/envtest_protobuf_informer_test.go). No ambient
kubeconfig or external cluster is needed.

The live runner builds one integration binary, lists its tests and runs
groups of at most 16 in fresh processes. This bounds the number of earlier
managers still represented in upstream's global Prometheus registry. It
compares the completed tests against the inventory and fails on skips or
missing and duplicate top-level tests. Use `make test-envtest-race` for
the same checks with Go race instrumentation.

The [shared runner](../scripts/test-contract.py) reads Go test events for each host.
It fails for an empty selection, a skip, an unfinished test or any difference in
the test names and run counts. Its summary counts distinct tests without
children. For a smaller comparison, run `make test-contract TEST_FLAGS='-run ^TestManagerWatchList'`.

The [direct comparison](../test/integration/parity_test.go) varies the source and
annotation for each controller independently. Each can be absent, empty,
or one of two nonempty values. That gives 256 objects for each of three
controller selections, with and without caching. The same matrix runs
on the original ConfigMap command, a discovered ConfigMap, and a custom
`Person` resource whose plural is `people`. Four workers process each batch. The test compares methods, paths, query parameters, PATCH content
types and decoded bodies in order per key. It also checks request counts.
Scheduling across keys, diagnostic text and JSON field order can differ.
