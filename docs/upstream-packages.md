# Find an upstream package

[Port a Go operator](porting.md) · [Blood packages](../pkg/README.md) · [Compatibility checklist](../COMPATIBILITY.md)

Look up a Go import after `sigs.k8s.io/controller-runtime/pkg/`.
For example, `pkg/manager` maps to `ctrl.new_manager` at setup and
`controller_runtime.Manager` at run time. The Go import paths below are
search terms. For Blood manifests use the [five SDK packages](SDK.md).
Unless qualified, the Blood names refer to `controller_runtime`.

The tables cover the public package names in the [pinned Go module](../test/go.mod).
A row tells you where to start a port. Use the [behavior checklist](../COMPATIBILITY.md)
for individual features and tests.

## Start and run an operator

| Go package | Blood entry point | What changes in a port |
| --- | --- | --- |
| `manager` | [`ctrl.new_manager`](manager.md), `Manager` | Register controllers, choose a serve method and supply the application callbacks. |
| `manager/signals` | [`Manager.serve_operators`](lifecycle.md) | Signal-aware serve methods own shutdown. The run methods allow the caller to control lifetime. |
| `config` | [`ctrl.Options`](manager.md#set-worker-and-timeout-defaults), `ControllerDefaults` | Specify default concurrency, group and kind overrides, and deadlines in milliseconds. |
| `cluster` | [`ManagedCluster`](manager.md#work-across-two-clusters) | Link two watched registrations, [attach a pool](manager.md#attach-an-application-owned-client) for direct calls or [share a cache](manager.md#attach-an-application-owned-cache) for read-only access. |
| `leaderelection` | [`LeaderElection`](lifecycle.md#run-replicas-with-leader-election) | Choose a Lease, ConfigMap or application lock. Check the shutdown and release policy. |
| `builder` | [`ctrl.Config.controller`](builder.md) | Start with the watched resource, add routing and filters, then complete registration. |
| `controller` | [`Registration`](controllers.md), `TypedController` | Choose a request key or a snapshot and set worker, retry and queue policies. |
| `reconcile` | [`Request` and `ReconcileResult`](operators.md#reconcile-a-key-including-after-deletion) | Return errors separately. A queued key can outlive its object. |
| `controller/priorityqueue` | [`controller_runtime.workqueue.ConcurrentPriorityQueue`](../pkg/workqueue/concurrent_priority.blood) | Higher priorities run first. Compare [aggregate and per-priority depth](observability.md#measure-concurrent-queues). |
| `controller/controllerutil` | [Object and ownership helpers](../pkg/controller/controllerutil/) | Use observed UIDs and versions to guard child updates, adoption and finalization. |
| `finalizer` | [`Finalizers<T>`](operators.md#coordinate-several-finalizers) | Register callbacks by finalizer key and handle object and status changes separately. |

## Read, watch and write resources

| Go package | Blood entry point | What changes in a port |
| --- | --- | --- |
| `client/config` | [`ctrl.Config`](../pkg/ctrl/config.blood) | Select the kubeconfig, in-cluster identity or endpoint explicitly. [Impersonation](client.md#use-a-restricted-identity-from-kubeconfig) is opt-in. Exec plugins are unsupported. |
| `client` | [`ApiClient`](client.md), [`TypedResource<T>`](typed-client.md) | Choose cached or live reads at the call site. Preserve the observed object for writes and [receive warnings](client.md#read-kubernetes-api-warnings) on one client or the [whole manager](client.md#receive-manager-warnings). |
| `client/apiutil` | [Discovery and REST mapping](../pkg/client/apiutil/) | Resolve the group, version, resource and scope through discovery or [supply a fixed map](client.md#run-without-discovery). |
| `client/interceptor` | [Operation interceptors](../pkg/client/interceptor/) | Scope an interceptor to a callback or configure it when the manager makes each worker client. |
| `scheme` | [`Scheme`](../pkg/client/apiutil/scheme.blood) | Register the versions, defaults and codecs the application needs. |
| `conversion` | [`Scheme.convert`](../pkg/client/apiutil/scheme.blood) | Supply conversions between versions. For the HTTP review endpoint see `webhook/conversion` below. |
| `cache` | [`CacheReader`](cache.md) | Configure selectors, indexes and [resync periods by kind and namespace](cache.md#set-cache-resync-periods). Wait for sync and [read selected values](cache.md#read-selected-values-without-copying-the-object) without copying the full object. [Handle list and watch failures](cache.md#recover-after-a-list-or-watch-failure) during recovery. |
| `cache/cacheapi` | [`CacheInformer`](../pkg/cache/cache_informer.blood), [`CacheListener`](../pkg/cache/cache_listener.blood) | Hold a resource handle while reading it. Stop listeners and release the handle when done. |
| `event` | [`ObjectEvent`](../pkg/predicate/event_predicates.blood), [`InformerEvent<T>`](../pkg/source/informer_source.blood) | Distinguish initial delivery, ordinary changes and lost objects. For Kubernetes Event writes use `recorder`. |
| `source` | [Typed sources and informer providers](../pkg/source/) | Attach a producer, a channel or an informer and provide the startup and stop behavior. |
| `handler` | [`EventMapper` and request handlers](../pkg/handler/) | Route changes by key, owner or indexed fields. |
| `predicate` | [`EventFilters`](manager.md#filter-root-notifications-independently) | Configure primary and secondary event filters independently. |

## Serve and observe a controller

| Go package | Blood entry point | What changes in a port |
| --- | --- | --- |
| `healthz` | [`Manager.add_readyz_check` and `Manager.add_healthz_check`](observability.md) | Give each check a name. Aggregate readiness also depends on cache sync. |
| `recorder` | [`ApiClient.record_event`](../pkg/event/recorder.blood) | Use the recorder attached to a manager worker and grant Events permissions. |
| `log` | [`ReconcileLogPlan` and log channels](observability.md#structured-reconciliation-logs) | Choose fields and send structured records to a bounded sink. |
| `log/zap` | [Application log consumer](../pkg/log/) | Supply the encoding and destination in the application. Blood has no Zap backend or Zap flag parser. |
| `metrics` | [Application metrics](observability.md#export-application-metrics) | Define bounded counters, gauges and histograms alongside runtime metrics. |
| `metrics/server` | [Metrics listener and handlers](../pkg/metrics/metrics_handlers.blood) | Use the manager listener, including optional TLS, and register literal paths. |
| `metrics/filters` | [Kubernetes authentication and authorization](../pkg/metrics/metrics_auth.blood) | Use TokenReview and SubjectAccessReview for scrapes. [Application filters](observability.md#filter-metrics-requests) can reject a request before either review. |
| `certwatcher` | [`CertificateWatcher`](webhooks.md#watch-a-serving-certificate) | Register a callback and refresh on demand or poll the pair. Manager listeners check files at handshake time. |
| `certwatcher/metrics` | [Certificate read counters](observability.md#watch-serving-certificate-reloads) | Monitor reads and failed refreshes across the manager’s reload-enabled webhook and metrics listeners. |
| `webhook` | [`WebhookServer` and `WebhookMux`](webhooks.md) | Choose the routes and supply the review handler. Check the HTTP and TLS limits. |
| `webhook/admission` | [`AdmissionTarget.decode`](webhooks.md#match-an-admission-subresource) | Match the submitted kind and REST target separately. Use `admission_request` for simpler same-version policies. |
| `webhook/authentication` | [`token_review`](webhooks.md#review-bearer-tokens) | Supply the token verifier. This is separate from authentication for metrics. |
| `webhook/conversion` | [`Scheme.conversion_review`](../pkg/webhook/admission/webhook_review_conversion.blood) | Register the conversion functions and serve ConversionReview on your chosen route. |
| `webhook/admission/metrics` | [Webhook metrics](../pkg/metrics/metrics_webhook.blood) | HTTP request counters and latency cover cohosted webhooks. There is no recovered-panic counter. |
| `webhook/conversion/metrics` | [Webhook metrics](../pkg/metrics/metrics_webhook.blood) | A native trap may stop the process. There is no conversion panic recovery series. |

## Test an operator

| Go package | Blood entry point | What changes in a port |
| --- | --- | --- |
| `client/fake` | [`ApiFake` and `ApiScript`](fake.md) | Use a stateful fake for object changes or an ordered script to verify requests. |
| `cache/informertest` | [`InformerChannel<T>`](../pkg/source/informer_source.blood) | Feed typed events for routing tests. Use a disposable API for real shared cache behavior. |
| `controller/controllertest` | [Queue implementations](../pkg/workqueue/) and [informer tests](../pkg/source/informer_source_test.blood) | Exercise the components directly. There is no combined fake controller and informer package. |
| `leaderelection/fake` | [`FakeElectionLock`](lifecycle.md#test-a-blocked-election) | Block writes to delay startup or cause leadership loss. Keep the fixture alive until the manager stops. |
| `envtest` | [`controller_runtime.envtest`](envtest.md) | Start a disposable control plane or attach to a dedicated test endpoint. There are no built-in workload controllers. |
| `envtest/komega` | [Native test example](envtest.md#use-the-test-package) | Assert the results of client calls with Blood tests. The SDK has no Gomega matcher layer. |

After changing the Go dependency, run `make check-upstream-packages` to
catch missing, stale or duplicate package rows. This checks the inventory.
The [verification runs](testing.md) exercise behavior.
