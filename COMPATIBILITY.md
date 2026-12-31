# Kubernetes controller-runtime compatibility

Compare Blood with **Go controller-runtime v0.25.3** and **client-go v0.37.4**, pinned in [go.mod](test/go.mod). This is a checklist of operator behaviors. The two languages expose different APIs.

**A checked box means Blood implements the behavior on that line.** An empty box identifies an upstream capability that still needs work. Where support is partial, the working part and the gap have separate boxes. Items vary greatly in scope, so a checkbox count would be a poor measure of percentage compatibility.

The latest local comparison passed **4,646 identical named cases on each host** with no skips. This count excludes parent test groups, native unit tests and separate comparisons with upstream libraries. It measures the project contract and gives no percentage of upstream compatibility.

The Kubernetes **1.37.0** fixture served 72 top-level built-in resources and 42 named JSON subresources covered by generated type checks. Live calls cover a subset. CRD support is tested separately.

Run `make gaps` to print only the unchecked items, grouped by area.
For a Go import path, use the [upstream package guide](docs/upstream-packages.md).

A typical controller that watches a CRD, maintains owned resources and reports status can use Blood today. The [Greeting operator](examples/greeting/README.md) exercises that lifecycle. **Use disposable credentials and clusters.** The current [Blood TLS implementation](scripts/blood-tls-client/README.md) is pre-alpha and unaudited.

## How to read the evidence

- **Upstream** links to a comparison with an actual Go library or controller. The Go host in [test/reference](test/reference/) has its own dispatcher, queue and cache.
- **Live** exercises a local Kubernetes API server and etcd. It does not imply a scheduler, kubelet or running Pods.
- **Shared** runs the same black-box test against both project hosts. **Native** covers the Blood implementation directly.
- The [client-go and transport section](#client-go-and-transport) separates adjacent Kubernetes tooling from the controller-runtime contract.

## Controllers and queues

Go exposes [controllers](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/controller), [reconciliation](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/reconcile) and [builders](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/builder).

- [x] Reconcile a namespace and name even when the object has been deleted. [Shared](test/conformance/requests_test.go)
- [x] Serialize each key, coalesce duplicates and run distinct keys concurrently. [Shared](test/conformance/queue_test.go)
- [x] Run a bounded typed queue over application keys, including composite keys with exact 64-bit integers. [Upstream](test/integration/envtest_stream_test.go)
- [x] Project a manager's cached root into an application key and run leader-only typed workers. [Upstream](test/integration/envtest_managed_typed_test.go) · [Shared](test/conformance/assignments_test.go)
- [x] Prioritize live work over the initial list, preserve FIFO ties and promote queued keys. [Upstream](test/integration/envtest_queue_metrics_test.go)
- [x] Return success, delayed requeue, rate-limited requeue, retryable error or terminal error. [Upstream](test/integration/envtest_metrics_test.go) · [Shared](test/conformance/results_test.go)
- [x] Override the priority of a delayed check, rate-limited poll or retry on error. Keep explicit zero distinct from inheritance. [Usage](docs/controllers.md#change-priority-on-requeue) · [Upstream](test/integration/requeue_priority_test.go) · [Shared](test/conformance/requeue_priority_test.go)
- [x] Configure exponential or fast/slow retry delays, a token bucket and a custom rate limiter. [Shared](test/conformance/retry_bucket_test.go) · [Native](pkg/workqueue/queue_rate_limiter_test.blood)
- [x] Apply cooperative per-attempt timeouts to ordinary manager reconcilers. [Upstream](test/integration/envtest_timeout_test.go)
- [x] Periodically reconcile cached keys without a new LIST. [Shared](test/conformance/controller_resync_test.go)
- [x] Resync static owned and mapped secondary resources independently of the primary and other consumers of the feed. [Guide](docs/manager.md#revisit-a-quiet-secondary-watch) · [Upstream](test/integration/envtest_secondary_resync_test.go) · [Shared](test/conformance/watch_sync_period_test.go)
- [ ] Inherit informer periods at namespace, kind and cache scope, with upstream jitter. Blood uses one explicit period per registered watch across its selected namespaces.
- [x] Apply an independent deadline to each typed attempt, retain initial event priority and report worker and queue metrics separately from projection. [Upstream](test/integration/envtest_typed_timeout_test.go) · [Shared](test/conformance/assignments_metrics_test.go)
- [ ] Recover a failed callback after a native panic or assertion trap. Blood handles returned errors, but a native trap can terminate the process.
- [x] Set an initial cache-sync deadline for each controller, including shared and streaming sources. [Upstream](test/integration/envtest_cache_sync_test.go) · [Shared](test/conformance/cache_sync_timeout_test.go)
- [x] Supply a replacement queue factory for standalone and managed typed controllers. [Upstream](test/integration/typed_queue_driver_test.go) · [Live](test/integration/envtest_queue_driver_test.go) · [Native](pkg/controller/typed_queue_driver_test.blood)
- [x] Replace ready-key storage on standard controller registrations. Customize insertion, duplicate notifications and dispatch order while retaining dirty keys, timers and rate limiting. [Upstream](test/integration/object_queue_test.go) · [Live](test/integration/envtest_object_queue_test.go) · [Native](pkg/workqueue/queue_storage_test.blood)
- [x] Replace the delay scheduler independently of ready storage. Apply custom deadlines to fixed requeues and retries, choose tie order and cancel waits on new events. [Upstream](test/integration/object_delays_test.go) · [Live](test/integration/envtest_object_delays_test.go) · [Native](pkg/workqueue/queue_delays_test.blood)
- [x] Replace a watched primary object queue, including deduplication, delayed and in-flight keys, and shutdown. A custom queue uses non-priority scheduling. [Upstream](test/integration/primary_queue_driver_test.go) · [Shared](test/conformance/manager_queue_driver_test.go) · [Native](pkg/workqueue/queue_driver_test.blood)
- [x] Share a typed workqueue across tasks with blocking Get, Done, delayed offers, explicit Forget, per-key rate history, and interruptible shutdown with drain. [Upstream](test/integration/concurrent_workqueue_test.go) · [Native](pkg/workqueue/concurrent_queue_test.blood)
- [x] Override the priority of a typed requeue in the default dispatcher. Carry the requested priority to custom queue drivers without changing their callback signature. [Guide](docs/operators.md#replace-a-typed-controllers-queue) · [Reference](test/reference/typed_result_priority_test.go) · [Upstream](test/integration/typed_concurrent_priority_test.go) · [Native](pkg/controller/typed_result_priority_test.blood)
- [x] Run a concurrent queue supplied by the application with standalone or managed typed workers. Cancel active HTTP reads, release every borrowed key and wake blocked workers on shutdown. [Blood](pkg/controller/typed_concurrent_queue.blood) · [Upstream](test/integration/concurrent_driver_test.go) · [Live](test/integration/envtest_concurrent_driver_test.go)
- [x] Share a concurrent queue directly between sources and workers for watched, cached request controllers. Dispatch starts after sync and leader activation. [Usage](docs/controllers.md#concurrent-request-queues) · [Shared](test/conformance/concurrent_queue_test.go) · [Live](test/integration/envtest_request_map_test.go)
- [x] Reconcile snapshots on a concurrent request queue. Read the latest eligible image, guard delayed work by UID and coalesce edits during a write. [Usage](docs/controllers.md#concurrent-request-queues) · [Shared](test/conformance/snapshot_queue_test.go) · [Live](test/integration/envtest_snapshot_queue_test.go)
- [x] Deliver periodic cached updates to concurrent request and snapshot queues. Coalesce busy keys and pause on a stale cache. [Guide](docs/controllers.md#periodic-reconciliation) · [Local API](test/integration/envtest_concurrent_resync_test.go) · [Native](pkg/cache/resync_test.blood)
- [x] Run a concurrent priority queue for request and snapshot callbacks. Promote pending work, merge timers and retain or override priority on requeue. [Usage](docs/controllers.md#prioritize-concurrent-work) · [Upstream](test/integration/concurrent_priority_test.go) · [Shared](test/conformance/concurrent_priority_test.go) · [Live](test/integration/envtest_concurrent_priority_test.go)
- [x] Prioritize projected typed keys, including retries, delayed work and explicit zero. Preserve FIFO ties and exact shard identity. [Guide](docs/operators.md#concurrent-typed-queues) · [Upstream](test/integration/typed_concurrent_priority_test.go) · [Shared](test/conformance/typed_concurrent_priority_test.go)
- [x] Reserve each built-in concurrent queue for one managed registration. Reject delayed or active keys and release a reservation on failed builder setup. [Guide](pkg/workqueue/README.md#reserve-a-queue-for-one-registration) · [Native](pkg/controller/request_queue_start_test.blood) · [Builder](pkg/builder/builder_queue_test.blood)
- [x] Delegate retry timing and retry history to the concurrent queue. A reconcile error schedules a rate-limited offer even if the API returned `Retry-After`. The [upstream dispatcher](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/internal/controller/controller.go#L482-L495) also passes priority and rate limiting on error. Use the [default dispatcher](docs/controllers.md#priority-and-throughput) for a server delay minimum. [Shared FIFO](test/conformance/concurrent_queue_test.go) · [Shared priority](test/conformance/concurrent_priority_test.go) · [Typed](test/conformance/typed_concurrent_priority_test.go)
- [x] Build a controller with a primary registration, ownership edges, secondary handlers, filters, projections and indexes. [Upstream](test/integration/controller_builder_test.go) · [Live](test/integration/envtest_cache_listener_test.go) · [Native](pkg/builder/builder_test.blood)
- [x] Register a typed controller through the builder. Feed it zero or more keys per cached snapshot plus independently filtered raw channel events. [Upstream](test/integration/typed_controller_builder_test.go) · [Live](test/integration/envtest_typed_builder_test.go) · [Native](pkg/builder/builder_typed_test.blood)
- [x] Register a typed external informer and handler or a late-source registry directly with the builder, including typed worker routes. [Upstream](test/integration/informer_builder_test.go) · [Blood](pkg/builder/builder_sources.blood) · [Tests](pkg/builder/builder_sources_test.blood)

## Watches and event routing

Go exposes [sources](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/source), [handlers](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/handler) and [predicates](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/predicate).

- [x] Watch primary resources and route child changes to controller owners or every matching owner. [Upstream](test/integration/envtest_cluster_owner_test.go)
- [x] Route across explicitly registered owner API versions and multiple ownership levels. [Upstream](test/integration/envtest_owner_versions_test.go) · [Shared](test/conformance/owns_branches_test.go)
- [x] Map a secondary event to one or more request keys, including roots missing from the cache. [Upstream](test/integration/envtest_request_map_test.go)
- [x] Index reverse dependencies with field paths or custom callbacks. [Upstream](test/integration/envtest_upstream_rollout_test.go) · [Shared](test/conformance/callback_index_test.go)
- [x] Filter root notifications by generation, resource version, labels, annotations or a custom callback. The cache still advances. [Shared](test/conformance/request_predicates_test.go)
- [x] Start a request producer after shared cache sync and consume external typed channels. [Shared](test/conformance/request_source_test.go) · [Upstream](test/integration/envtest_stream_test.go)
- [x] Subscribe and unsubscribe at runtime to named objects, indexed fields or collections from a reconciler. [Shared](test/conformance/dynamic_slots_test.go) · [Live](test/integration/envtest_dynamic_cluster_test.go)
- [x] Filter each static secondary watch with built-in or custom predicates, preserving old and new routing state. [Upstream](test/integration/envtest_request_map_test.go) · [Shared](test/conformance/watch_filter_test.go)
- [x] Identify deletes inferred on relist with `ObjectEvent.delete_state_unknown`. [Source](pkg/predicate/event_predicates.blood) · [Shared](test/conformance/watch_filter_test.go)
- [x] Handle initial, create, update, delete and missed-delete events independently for static secondary watches. [Upstream](test/integration/envtest_request_handlers_test.go) · [Shared](test/conformance/request_handlers_test.go) · [Native](pkg/handler/request_handler_test.blood)
- [x] Fan out generic channel events to multiple controllers with bounded buffers and per-subscriber predicates and handlers. [Upstream](test/integration/channel_source_test.go) · [Live](test/integration/envtest_channel_source_test.go) · [Native](pkg/source/channel_source_test.blood)
- [x] Attach application listeners to active dynamic feeds. Replay the snapshot, deliver changes and relist tombstones, then disconnect when the controller drops the dependency. [Upstream](test/integration/dynamic_listener_test.go) · [Live](test/integration/envtest_dynamic_listener_test.go) · [Native](pkg/cache/cache_listener_dynamic_test.blood)
- [x] Queue keys while an external source loads, then dispatch after the source and the shared caches are ready. [Upstream](test/integration/syncing_source_test.go) · [Live](test/integration/envtest_syncing_source_test.go) · [Native](pkg/source/source_sync_test.blood)
- [x] Attach typed sources to a running controller, return start errors to the caller and route later events to that controller. [Upstream](test/integration/envtest_late_source_test.go) · [Native](pkg/source/watch_sources_test.blood)
- [x] Subscribe to third-party informer events through a typed provider, bounded channel or cache listener. Filter initial creates, updates and tombstones and remove the subscription on exit. [Upstream](test/integration/informer_source_test.go) · [Live](test/integration/envtest_informer_source_test.go) · [Native](pkg/source/informer_source_test.blood)
- [x] Combine a startup informer with a late registry. Return a late informer's attachment result to its caller, without waiting for initial sync or the first event. [Upstream](test/integration/late_informer_test.go) · [Live](test/integration/envtest_late_informer_test.go) · [Native](pkg/source/watch_sources_informer_test.blood)

## Cache and informers

Go exposes [cache options and informer handles](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/cache). Blood exposes a [CacheReader](pkg/cache/reader.blood) and registration policies.

- [x] Share initial lists, watches and cached data across compatible registrations. [Shared](test/conformance/informer_test.go)
- [x] Watch all namespaces, selected namespaces, one namespace or cluster-scoped resources. [Upstream](test/integration/envtest_namespaces_test.go) · [Live](test/integration/envtest_dynamic_cluster_test.go)
- [x] Set manager-wide cache label and field selectors. Inherit each independently through kind and namespace overrides, including dynamic feeds. [Guide](docs/cache.md#set-manager-wide-cache-selectors) · [Shared](test/conformance/cache_defaults_test.go) · [Live](test/integration/envtest_cache_defaults_test.go) · [Native](pkg/cache/watch_defaults_test.blood)
- [x] Scope label and field selectors by kind and namespace. [Upstream](test/integration/envtest_namespace_filters_test.go)
- [x] Combine a global fallback with per-namespace selectors and exclude explicitly configured namespaces from the global watch. [Upstream](test/integration/envtest_namespace_filters_test.go) · [Shared](test/conformance/wildcard_namespace_selectors_test.go) · [Native](pkg/cache/watch_wildcard_test.blood)
- [x] Configure managed-field removal by default, per kind or per namespace, including explicit opt-outs. [Upstream](test/integration/envtest_namespace_transforms_test.go) · [Shared](test/conformance/namespace_transforms_test.go)
- [x] Enable or disable ordinary watch bookmarks at manager, kind and namespace scope. Blood always requests the end marker for explicit streaming initialization. [Upstream](test/integration/envtest_namespace_transforms_test.go) · [Shared](test/conformance/watch_bookmarks_test.go)
- [x] Watch metadata only, remove managed fields or status, or apply a custom cache transform. [Upstream](test/integration/envtest_upstream_rollout_test.go) · [Native](pkg/cache/cache_transform_callback_test.blood)
- [x] Read cached objects and query registered indexes without issuing a live GET. [Shared](test/conformance/cache_reader_test.go)
- [x] Limit matching cache results across selected namespaces after label and field filtering. [Cache guide](docs/cache.md#read-the-shared-cache-from-a-reconciler) · [Shared](test/conformance/cache_limit_test.go) · [Live](test/integration/envtest_cache_limit_test.go)
- [x] Choose live reads or explicit read-through and cache bypass for object and collection dependencies. [Upstream](test/integration/envtest_read_through_test.go)
- [x] Page snapshots, restart expired lists, resume watches from resource versions and recover from HTTP 410. [Shared](test/conformance/list_recovery_test.go) · [Shared](test/conformance/watch_recovery_test.go)
- [x] Stream an initial collection with bookmarks and fall back to LIST when unsupported. [Live](test/integration/envtest_manager_stream_test.go)
- [x] Opt in to read-your-writes on registered full-object caches, with per-call bypass for reads and writes. [Upstream](test/integration/envtest_consistency_test.go) · [Shared](test/conformance/read_your_writes_test.go) · [Native](pkg/cache/consistency_test.blood)
- [x] Confirm a full-object write through a transformed or metadata-only feed. Blood uses one barrier per shared feed. Upstream tracks each representation separately. [Upstream](test/integration/envtest_consistency_test.go) · [Shared](test/conformance/read_your_writes_projection_test.go)
- [x] Confirm writes on synced, unfiltered dynamic feeds and isolate retired feed generations. [Upstream](test/integration/envtest_consistency_test.go) · [Shared](test/conformance/read_your_writes_dynamic_test.go) · [Blood](pkg/cache/consistency_dynamic.blood)
- [x] Pin a cached UID for named deletes, reject unguarded collection deletion on tracked feeds and wait for deletion confirmation. [Go](test/reference/consistency_delete_test.go) · [Native](pkg/cache/consistency_delete_test.blood)
- [x] Measure Get and List cache waits by outcome using the upstream histogram buckets. [Shared](test/conformance/consistency_metrics_test.go) · [Native](pkg/metrics/metrics_consistency_test.blood)
- [x] Track parent revisions after updates, patches and apply through same-kind subresources and `autoscaling/v1` Scale. Virtual creates such as eviction stay outside the barrier. [Upstream](test/integration/envtest_scale_consistency_test.go) · [Go](test/reference/consistency_subresource_test.go) · [Native](pkg/cache/consistency_subresource_test.blood)
- [x] Add and remove listeners on synced static informers. Deliver initial rows, old and new images and tombstones with independent sync status and bounded overflow. [Upstream](test/integration/envtest_cache_listener_test.go) · [Native](pkg/cache/cache_listener_test.blood)
- [x] Resync one listener with a scoped timer without relisting objects or waking other listeners. [Upstream](test/integration/cache_listener_test.go) · [Native](pkg/cache/cache_listener_resync_test.blood)
- [x] Start, synchronize, index, share and release an informer without a primary object. Stop the watch on final release and reacquire a fresh snapshot. [Upstream](test/integration/envtest_lazy_informer_test.go) · [Native](pkg/cache/cache_informer_test.blood)
- [ ] Supply arbitrary informer constructors or replace existing static feeds at runtime. Explicit handles use the manager's dynamic feed configuration.
- [x] Log retry, relist or stop once per failure that reaches the shared watch loop. Internal HTTP retries appear in [REST metrics](test/conformance/api_watch_retries_test.go). [Live](test/integration/envtest_watch_errors_test.go) · [Shared](test/conformance/watch_errors_test.go)
- [ ] Configure the full set of default and per-object cache flags, including unsafe no-deep-copy reads and raw reflector callbacks.

## Kubernetes client and types

Compare [client.Client](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/client), [REST mapping](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/client/apiutil), [interceptors](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/client/interceptor) and [scheme registration](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/scheme).

- [x] Discover arbitrary CRDs and built-in resources, including scope, preferred versions, irregular plurals and advertised subresources. [Upstream](test/integration/envtest_rest_mapping_test.go)
- [x] Get, list, watch, create, update, patch, delete and delete collections using native JSON requests. [Shared](test/conformance/client_test.go) · [Live](test/integration/envtest_client_test.go)
- [x] Use metadata-only reads, selectors, continuation tokens and resource-version constraints. [Shared](test/conformance/client_metadata_test.go) · [Live](test/integration/envtest_client_stream_test.go)
- [x] Use typed projections for reads, lists and watches while keeping the observed JSON. [Native](pkg/client/typed/typed_resource_test.blood) · [Source](pkg/client/typed/typed_watch.blood)
- [x] Create typed objects with fixed or generated names and dry-run options. [Upstream](test/integration/envtest_typed_create_test.go)
- [x] Issue typed parent and status PUTs with the observed revision and return the new object, retaining fields outside the typed projection. [Live](test/integration/envtest_typed_update_test.go) · [Native](pkg/client/typed/typed_update_test.blood)
- [x] Apply optimistic typed merge patches to objects or status while protecting unrepresented fields. [Upstream](test/integration/envtest_typed_merge_test.go)
- [x] Submit JSON Patch, merge patch or caller-supplied strategic merge patches. [Shared](test/conformance/client_write_test.go)
- [x] Use server-side apply with field ownership, conflict handling and forced ownership. [Upstream](test/integration/envtest_apply_test.go)
- [x] Get, conditionally update or patch, preview and apply replicas via the Scale endpoint with its own RBAC. [Upstream](test/integration/envtest_scale_test.go) · [Blood](pkg/client/scale.blood)
- [x] Read and write JSON subresources such as status, scale or eviction when advertised by the API. [Shared](test/conformance/client_subresources_test.go)
- [x] Handle dry runs, field validation, delete preconditions and structured Kubernetes status errors. [Shared](test/conformance/client_options_test.go) · [Shared](test/conformance/client_status_test.go)
- [x] Register typed bindings, defaults and hub-and-spoke conversions. [Native](pkg/client/apiutil/scheme_test.blood)
- [x] Resolve resources to one or all candidate kinds, list REST mappings and singularize resource names from discovery snapshots. [Upstream](test/integration/restmapper_test.go) · [Native](pkg/client/apiutil/restmapper_test.blood)
- [x] Query live discovery in either direction and refresh cached misses within a group. [Upstream](test/integration/restmapper_live_test.go) · [Live](test/integration/envtest_mapper_refresh_test.go) · [Native](pkg/client/apiutil/restmapper_live_test.blood)
- [x] Load aggregated discovery v2, retain scope and subresource kinds, and exclude stale versions. [Upstream](test/integration/aggregated_discovery_test.go) · [Live](test/integration/envtest_aggregated_discovery_test.go) · [Native](pkg/client/apiutil/aggregated_discovery_test.blood)
- [x] Expire successful lookups and automatically discover a new preferred version on the next live lookup. Detached snapshots require an explicit rebuild. [Upstream](test/integration/envtest_discovery_expiry_test.go) · [Native](pkg/client/apiutil/discovery_age_test.blood)
- [x] Generate strategic merge patches for declared keyed and atomic list paths, including nested edits, deletions, ordering and optional revision checks. [Upstream](test/integration/strategic_merge_test.go) · [Live](test/integration/envtest_strategic_merge_test.go) · [Native](pkg/client/patch/strategic_merge_test.blood)
- [x] Load keyed and atomic list policies from OpenAPI v3 for a built-in type, including nested local references. [Upstream](test/integration/envtest_strategic_merge_test.go) · [Native](pkg/client/patch/strategic_openapi_test.blood)
- [x] Generate and apply `$retainKeys`, string-list additions, deletions and order directives. [Upstream](test/integration/strategic_directives_test.go) · [Native](pkg/client/patch/strategic_directives_test.blood)
- [x] Generate and apply primitive list patches for unique integers and booleans, including OpenAPI v3 lookup and fake writes. [Upstream](test/integration/strategic_primitive_test.go) · [Native](pkg/client/patch/strategic_primitive_test.blood)
- [x] Generate and apply strategic patches to homogeneous number lists, including decimal and exponent aliases that round-trip without loss. [Upstream](test/integration/strategic_numbers_test.go) · [Native](pkg/client/patch/strategic_numbers_test.blood)
- [ ] Match every strategic directive and ordering edge case. Mixed numeric classes and values that would silently lose precision are rejected.
- [x] Receive bounded HTTP warning records on direct client operations, each list page and watch connection setup. Keep duplicates and report warnings on a final error. [Guide](docs/client.md#read-kubernetes-api-warnings) · [Upstream](test/reference/api_warnings_test.go) · [Paired](test/reference/api_warnings_contract_test.go) · [Live](test/integration/envtest_api_warnings_test.go)
- [ ] Decode legacy RFC 2047 warning text and match the full range of upstream warning sizes and callback routing.
- [x] Default field validation on creates, updates and patches. Preserve per-call overrides and the separate Apply behavior. [Guide](docs/client.md#scope-client-defaults) · [Upstream](test/reference/client_field_validation_test.go) · [Paired](test/reference/client_field_validation_contract_test.go)
- [x] Scope a client to a namespace, field owner and dry-run policy. [Upstream](test/integration/client_defaults_test.go) · [Native](pkg/client/client_defaults_test.blood)
- [x] Apply nested client preflight checks to validated object operations, subresources and paginated reads. [Upstream](test/integration/client_interceptor_test.go) · [Native](pkg/client/interceptor/client_interceptor_test.blood)
- [x] Inspect or reject object responses and transform a successful full-object GET without changing identity, metadata or status. [Upstream](test/integration/client_response_interceptor_test.go) · [Native](pkg/client/interceptor/client_interceptor_reply_test.blood)
- [x] Intercept direct, typed and fake watches. Reject opening a watch, filter events or replace object data while preserving identity, metadata and status. [Upstream](test/integration/watch_interceptor_test.go) · [Live](test/integration/envtest_watch_interceptor_test.go) · [Native](pkg/client/interceptor/client_watch_interceptor_test.blood)
- [x] Transform full-object LIST items in typed, unstructured and fake clients while preserving page metadata and object identity. [Upstream](test/integration/client_list_transform_test.go) · [Live](test/integration/envtest_list_transform_test.go) · [Native](pkg/client/interceptor/client_interceptor_list_test.blood)
- [x] Rewrite or reject parent CREATE and UPDATE bodies while protecting identity, metadata and status. [Upstream](test/integration/client_write_transform_test.go) · [Live](test/integration/envtest_typed_update_test.go)
- [x] Rewrite or reject merge, strategic merge and server-side apply bodies on the parent or `/status` while preserving revisions. [Upstream](test/integration/client_patch_transform_test.go) · [Live](test/integration/envtest_patch_transform_test.go) · [Native](pkg/client/interceptor/client_interceptor_patch_test.blood)
- [x] Transform JSON Patch arrays and discovered JSON subresource bodies. Rewrite GET and write replies and mask structured failure messages while preserving identity and retry information. [Shared](test/conformance/client_intercepts_test.go) · [Native](pkg/client/interceptor/client_transform_test.blood)
- [x] Observe watch bookmarks, mask watch failures and keep, drop, replace or reject individual Pod log chunks. [API](pkg/client/interceptor/) · [Shared](test/conformance/client_intercepts_test.go)
- [x] Delegate, reject or supply a validated object reply for a client call or LIST page. Synthetic writes leave the tracker, patch counters and cache acknowledgements untouched. [API](pkg/client/interceptor/client_operation.blood) · [Upstream](test/integration/operation_interceptor_test.go) · [Native](pkg/client/interceptor/client_operation_test.blood)
- [x] Supply transient replies without a stored revision for typed create-only requests and discovered POST subresources, including Pod eviction acknowledgements. [Upstream](test/integration/operation_action_test.go) · [Native](pkg/client/interceptor/client_action_reply_test.blood)
- [x] Provide a complete direct or typed watch stream from an application channel. Validate events and release blocked producers on cancellation or rejection. [Guide](docs/client.md#supply-a-watch-stream) · [Upstream](test/integration/provided_watch_test.go) · [Native](pkg/client/interceptor/provided_watch_test.blood)
- [x] Provide binary Pod logs for finite and streaming reads. Enforce namespace, Pod, container and output limits, and wake blocked callers on cancellation. [Guide](docs/client.md#supply-pod-logs) · [Upstream](test/integration/provided_logs_test.go) · [Native](pkg/client/interceptor/provided_logs_test.blood)
- [ ] Replace complete transports, or change identity and status after a server write.
- [x] Generate typed apply configurations for CRDs with optional fields, status guards and a matching fake registration. [Generator](cmd/crdgen/src/configuration.blood) · [Blood](test/bloodclient/src/generated_apply.blood) · [Live](test/integration/envtest_generated_apply_test.go)
- [x] Fetch bounded OpenAPI v3 documents by group and version with the native API client. [Shared](test/conformance/client_openapi_test.go) · [Live](test/integration/envtest_openapi_client_test.go)
- [x] Generate typed reads and sparse apply for listable built-in resources from OpenAPI v3. Type-checked 65 on Kubernetes 1.37.0 and compared ConfigMap and Deployment writes with Go. [Inventory and live test](test/integration/envtest_generated_builtins_test.go) · [Consumer](cmd/crdgen/testdata/workload_program.blood.in)
- [x] Generate separate typed inputs and replies for all seven create-only resources in the tested Kubernetes 1.37.0 API. Verify eight POSTs and the Pod binding side effect. [Upstream](test/integration/envtest_generated_actions_test.go) · [Blood](cmd/crdgen/testdata/action_program.blood.in) · [Native](pkg/client/typed/typed_action_test.blood)
- [x] Generate typed create-only subresources for Pod binding, Pod eviction and ServiceAccount token requests. Validate discovery, honor dry run and decode the server's actual result type. [Generator](cmd/crdgen/src/openapi_subaction.blood) · [Live](test/integration/envtest_generated_subactions_test.go)
- [x] Generate revision-aware typed operations for 39 JSON subresources in the test server, including scale and status. Deployment scale and status have live GET, PUT, merge and apply comparisons. [Inventory](test/integration/envtest_generated_builtins_test.go) · [Live](test/integration/envtest_generated_subobjects_test.go) · [Native](pkg/client/typed/typed_subresource_test.blood)
- [x] Decode standalone JSON and registered protobuf envelopes by their own version and kind. Read unstructured objects, lists, metadata and Status, or validate stored objects against a typed binding. [Guide](docs/client.md#decode-a-detached-kubernetes-document) · [Native](pkg/runtime/wire_codec_test.blood) · [Comparison](test/wirecontract/roundtrip_test.go)
- [x] Decode detached JSON and protobuf objects and lists into another registered version. Run source defaults before conversion and opt into list traversal. [Guide](docs/client.md#decode-into-another-registered-version) · [Upstream](test/integration/scheme_versioned_codec_test.go)
- [x] Run a defaulting function once on the source list, including empty lists, before conversion. Preserve item identity and validate the returned collection. [Blood](pkg/client/apiutil/scheme_list_default.blood) · [Tests](pkg/client/apiutil/scheme_list_default_test.blood)
- [ ] Supply built-in conversion and defaulting for every served Kubernetes version and arbitrary binary codecs.

## Operator helpers

Compare [controllerutil](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/controller/controllerutil) and the [finalizer registry](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/finalizer).

- [x] Add, detect and remove finalizers, perform cleanup and protect replacement objects. [Upstream](test/integration/envtest_test.go) · [Shared](test/conformance/operator_recovery_test.go)
- [x] Set and remove controller or ordinary owner references, check scope and refuse conflicting adoption. [Upstream](test/integration/envtest_owner_reference_test.go)
- [x] Reconcile a desired subset with create-or-patch, or use create-or-update with a callback. [Upstream](test/integration/envtest_create_patch_test.go)
- [x] Patch status and maintain observed generation, conditions and transition times. [Shared](test/conformance/operator_conditions_test.go) · [Native](pkg/controller/controllerutil/conditions_test.blood)
- [x] Compute changes in a create-or-patch callback and return distinct status-only and combined outcomes. [Upstream](test/integration/envtest_create_patch_status_test.go) · [Shared](test/conformance/client_create_patch_status_test.go) · [Native](examples/greeting/src/create_or_patch_status_test.blood)
- [x] Edit complete objects in create-or-update and create-or-patch callbacks, including field removal, finalizers, owners and separate status patches. [Upstream](test/integration/create_or_edit_test.go) · [Live](test/integration/envtest_create_or_edit_test.go) · [Status](test/integration/envtest_create_patch_status_test.go)
- [x] Read, set and remove nested unstructured fields using literal map keys and exact integer values. [Upstream](test/integration/unstructured_fields_test.go) · [Native](pkg/client/unstructured_test.blood)
- [x] Edit owner references in memory by API group, kind and name, including migration across versions and UIDs. [Upstream](test/integration/owner_helpers_test.go) · [Native](pkg/controller/controllerutil/owner_helpers_test.blood)
- [x] Dispatch named finalizers, aggregate object and status changes, and retain failed keys for retry. [Upstream](test/integration/finalizer_test.go) · [Native](pkg/controller/controllerutil/finalizers_test.blood)

## Manager and high availability

Compare the Go [manager](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/manager) and [cluster](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/cluster) APIs.

- [x] Choose worker counts by controller, group and kind or manager. Inherit or override the manager's per-attempt timeout. [Guide](docs/manager.md#set-worker-and-timeout-defaults) · [Blood](pkg/manager/controller_defaults.blood) · [Upstream](test/integration/controller_defaults_test.go)
- [x] Run multiple controllers, independent queues and different callback types in one manager. [Live](test/integration/envtest_mixed_test.go)
- [x] Run background tasks on every replica or only on the leader, propagate failure and join on shutdown. [Shared](test/conformance/manager_runnables_test.go)
- [x] Elect a leader with a Lease, renew it, wait on standby and handle takeover. [Live](test/integration/envtest_election_test.go)
- [x] Warm a standby cache and delay reconciliation until leadership. [Upstream](test/integration/envtest_warmup_test.go)
- [x] Release a held Lease after orderly worker shutdown when explicitly enabled. [Live](test/integration/envtest_release_test.go)
- [x] Serve admission while standing by and stop on listener or startup failures. [Shared](test/conformance/manager_webhooks_test.go)
- [x] Cancel outstanding watches and workers during signal-driven shutdown. [Shared](test/conformance/lifecycle_test.go)
- [x] Add tasks to a running manager and wait for an election notification. [Upstream](test/integration/envtest_manager_add_test.go) · [Shared](test/conformance/manager_add_test.go) · [Native](pkg/manager/manager_handle_test.blood)
- [x] Stop a running manager through an application handle and join in-flight work before optional Lease release. [Upstream](test/integration/envtest_manager_stop_test.go) · [Shared](test/conformance/manager_stop_test.go)
- [x] Supply manager-scoped application values to runnables, sources, reconcilers and typed handlers independently of logging. [Upstream](test/integration/envtest_channel_source_test.go) · [Native](pkg/manager/manager_context_test.blood)
- [x] Build typed application values per startup group for all-replica, warmup and leader callbacks. Each reader receives its own copy. [Guide](docs/lifecycle.md#share-application-values-with-manager-callbacks) · [Native](pkg/manager/group_context_test.blood) · [Upstream](test/integration/envtest_channel_source_test.go)
- [ ] Support arbitrary non-serializable values, separate deadlines per group and internal cache and server context factories. Blood uses `std.Json` snapshots and task cancellation.
- [x] Configure all-replica, warm or leader-only startup per controller and share watches across takeover. [Upstream](test/integration/envtest_controller_election_test.go) · [Shared](test/conformance/controller_election_test.go) · [Shared](test/conformance/controller_election_shared_test.go) · [Native](pkg/controller/controller_election_test.blood)
- [x] Use independent election credentials and a separate cluster, with custom Lease labels. [Upstream](test/integration/envtest_release_test.go) · [Shared](test/conformance/election_client_test.go) · [Shared](test/conformance/election_labels_test.go)
- [x] Inject a lock provider with application-owned persistence, conflict retries and release after worker shutdown. [Upstream](test/integration/envtest_lock_provider_test.go) · [Blood](test/bloodclient/src/lock_provider.blood) · [Native](pkg/leaderelection/election_lock_test.blood)
- [x] Run a ConfigMap election on a separate API server and hand off to another implementation while preserving external fields. [Upstream](test/integration/envtest_release_test.go) · [Shared](test/conformance/election_lock_test.go)
- [x] Drain admitted webhook requests during a clean manager stop while keeping diagnostics and active leader election running until completion or timeout. [Upstream](test/integration/envtest_webhook_drain_test.go) · [Shared](test/conformance/webhook_drain_test.go)
- [x] Set a shared manager shutdown deadline, keep the Lease renewed while work drains, and report a timeout. [Upstream](test/integration/envtest_webhook_drain_test.go) · [Shared](test/conformance/graceful_shutdown_timeout_test.go) · [Blood](pkg/manager/manager_shutdown.blood)
- [ ] Release a held Lease on a forced shutdown timeout when release-on-cancel is enabled. Upstream attempts a release. Both project hosts leave the Lease to expire after a timeout. [Live comparison](test/integration/envtest_webhook_drain_test.go) · [Guide](docs/webhooks.md#set-a-manager-shutdown-deadline)
- [x] Opt into ordered shutdown with a shared deadline. Join all-replica tasks before leader tasks, then stop shared caches, drain admitted webhooks and finish diagnostics before releasing a held Lease. [Shared](test/conformance/manager_shutdown_order_test.go) · [Live](test/integration/envtest_shutdown_order_test.go) · [Blood](pkg/manager/manager_shutdown_order.blood)
- [ ] Match upstream warmup, independently managed cache and server lifetimes for every group. A controller's private cache still stops with the controller.
- [x] Link controllers across independently authenticated clusters with per-cluster cached reads and live writes under one manager and election. [Upstream](test/integration/envtest_cluster_link_test.go) · [Blood](test/bloodclient/src/cluster_link.blood) · [Native](pkg/cluster/cluster_link_test.blood)
- [x] Configure worker clients per registration. Supply namespace, field owner, field validation, dry run, discovery and wire options and intercept object operations across timed attempts. [Guide](docs/manager.md#configure-a-controllers-worker-clients) · [Upstream](test/integration/managed_client_helper_test.go) · [Live](test/integration/envtest_managed_client_test.go)
- [ ] Supply arbitrary cache or client implementations and attach externally managed clusters. A worker factory configures native clients.

## Admission, authentication and conversion webhooks

Compare [webhook servers](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/webhook), [admission](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/webhook/admission), [conversion](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/webhook/conversion) and [certificate watching](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/certwatcher).

- [x] Answer v1 and v1beta1 TokenReview requests with application-supplied decisions, verified audiences and user fields. The application supplies the credential verifier. [Guide](docs/webhooks.md#review-bearer-tokens) · [Upstream](test/integration/authentication_token_review_test.go) · [Blood](pkg/webhook/authentication/token_review.blood)
- [x] Serve validating and mutating AdmissionReviews with decisions, JSON patches and warnings. [Live](test/integration/envtest_webhook_test.go)
- [x] Convert batched CRD objects through a hub while preserving their identities. [Live](test/integration/envtest_service_test.go) · [Shared](test/conformance/webhook_scheme_test.go)
- [x] Run the HTTPS server alone or alongside controllers and expose a Kubernetes Service. [Live](test/integration/envtest_service_test.go)
- [x] Require client certificates from a dedicated CA for admission, including on cohosted servers. [Upstream](test/integration/envtest_webhook_mtls_test.go)
- [x] Reload serving credentials from files and retain the last valid pair after a failed rotation. [Live](test/integration/envtest_rotation_test.go)
- [x] Route literal GET and JSON POST endpoints through composable HTTP handlers and check TLS listener startup. [Upstream](test/integration/envtest_webhook_tools_test.go) · [Shared](test/conformance/webhook_tools_test.go) · [Native](pkg/webhook/webhook_mux_test.blood)
- [x] Match the admission kind, parent resource and subresource independently, including autoscaling/v1 Scale on apps/v1 deployments/scale. [Guide](docs/webhooks.md#match-an-admission-subresource) · [Upstream](test/reference/admission_target_test.go) · [Paired](test/reference/admission_target_contract_test.go) · [Live](test/integration/envtest_admission_target_test.go)
- [x] Access admission identity, original and converted types, options, old object, dry-run presence and selected HTTP headers. Return audit annotations and warnings. [Live](test/integration/envtest_admission_context_test.go) · [Shared](test/conformance/webhook_admission_context_test.go)
- [x] Route GET, HEAD, DELETE and JSON POST, PUT and PATCH by literal or parameterized path. Preserve literal precedence and bounded metrics. [Shared](test/conformance/webhook_routes_test.go) · [Upstream](test/integration/envtest_webhook_tools_test.go)
- [x] Route terminal `{path...}` captures, method fallbacks and explicit HEAD overrides. Support bounded extension methods such as PROPFIND. [Shared](test/conformance/webhook_files_test.go) · [Go mux comparison](test/reference/webhook_mux_test.go) · [Native](pkg/webhook/webhook_mux_test.blood)
- [x] Return JSON or text with a custom status, bounded headers, HEAD framing and bodyless 204 responses. [Guide](docs/webhooks.md#return-a-custom-http-response) · [Shared](test/conformance/webhook_responses_test.go) · [Upstream](test/integration/envtest_webhook_responses_test.go)
- [ ] Support unrestricted HTTP methods, escaped paths, streaming responses and arbitrary HTTP handlers.
- [x] Log per-request admission decisions through a bounded structured sink, without payloads or free-form status text. [Live](test/integration/envtest_admission_context_test.go) · [Shared](test/conformance/webhook_admission_logs_test.go)
- [x] Add validated fields or suppress admission decision logs per request. [Guide](docs/observability.md#choose-fields-for-each-admission-request) · [Upstream](test/integration/admission_log_constructor_test.go) · [Live](test/integration/envtest_admission_log_constructor_test.go)
- [ ] Recover callbacks after a native panic and inject arbitrary logger implementations into HTTP handlers.
- [ ] Expose the same TLS option hooks and protocol choices. The current native webhook transport uses TLS 1.3 and HTTP/1.1.

## Observability

Compare [metrics](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/metrics), the [metrics server](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/metrics/server), [health checks](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/healthz), [recorders](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/recorder) and [logging](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/log).

- [x] Expose named health and readiness probes, including cache sync and leadership checks. [Shared](test/conformance/manager_checks_test.go)
- [x] Scrape reconcile results, errors, timeouts, worker gauges and classic duration histograms. [Upstream](test/integration/envtest_metrics_test.go)
- [x] Scrape depth by priority, adds, retries, running time and queue and work durations on the default dispatcher. [Upstream](test/integration/envtest_queue_metrics_test.go)
- [x] Scrape `leader_election_master_status` by Lease ID on standby and after takeover. [Upstream](test/integration/envtest_warmup_test.go)
- [x] Scrape cohosted webhook HTTP outcomes, active requests and latency by registered path. [Upstream](test/integration/envtest_webhook_metrics_test.go) · [Shared](test/conformance/webhook_metrics_test.go)
- [x] Record Kubernetes Events, aggregate repeated events and batch series updates. [Live](test/integration/envtest_event_series_test.go)
- [x] Opt in to controller-runtime probe reports, exclusion parameters, named checks and HTTP 500 failures. [Upstream](test/integration/envtest_manager_add_test.go) · [Shared](test/conformance/probe_compat_test.go)
- [x] Move health and readiness endpoints, route named checks and support ordinary HTTP methods including HEAD in compatibility mode. [Upstream](test/integration/envtest_probe_routing_test.go) · [Shared](test/conformance/probe_endpoint_names_test.go)
- [ ] Match unrestricted probe routing. Blood uses bounded literal paths and payloads, limits reflected exclusion names and requires cache sync on aggregate readiness.
- [x] Count REST attempts by HTTP status, host and method, including open watches, failed connections and retries. [Upstream](test/integration/envtest_rest_metrics_test.go) · [Shared](test/conformance/rest_metrics_test.go) · [Native](pkg/metrics/metrics_rest_test.blood)
- [x] Choose REST duration, request size and response size histograms by API host and verb. [Upstream](test/integration/envtest_rest_histogram_test.go) · [Shared](test/conformance/rest_histograms_test.go) · [Native](pkg/metrics/metrics_rest_histogram_test.blood)
- [x] Share a configurable API token bucket across discovery, pagination and workers. Track the wait histogram by host and verb, including cancellation. [Upstream](test/integration/envtest_api_rate_limit_test.go) · [Shared](test/conformance/api_rate_metrics_test.go) · [Blood](pkg/client/transport/api_rate.blood)
- [x] Retry ordinary reads and unopened watch handshakes separately on bounded server backpressure. Record each retry response and keep a single duration per logical read. [Upstream](test/integration/envtest_rest_retry_test.go) · [Reads](test/conformance/api_request_retries_test.go) · [Watches](test/conformance/api_watch_retries_test.go)
- [x] Observe actual local DNS lookups, including failures, with the upstream REST duration histogram and host label. IP literals produce no DNS samples. [Shared](test/conformance/rest_dns_test.go) · [Native](pkg/client/transport/endpoint_dns_test.blood)
- [x] Register application counters, gauges and classic histograms with bounded labels on the manager’s metrics endpoint. [Guide](docs/observability.md#export-application-metrics) · [Upstream](test/integration/application_metrics_test.go) · [Native](pkg/metrics/application_metrics_test.blood)
- [ ] Export the same built-in `workqueue_*` samples from concurrent drivers. These expose controller metrics and own their queue instrumentation. [Shared](test/conformance/concurrent_priority_test.go)
- [ ] Add panic, process and runtime instrumentation with upstream registration options.
- [x] Serve HTTPS metrics on a dedicated loopback listener with optional client certificates and serving certificate rotation. [Upstream](test/integration/envtest_metrics_tls_test.go) · [Shared](test/conformance/metrics_tls_test.go)
- [x] Authorize each metrics scrape through Kubernetes TokenReview and SubjectAccessReview. The native hosts do not cache decisions. [Upstream](test/integration/envtest_metrics_filter_test.go) · [Shared](test/conformance/metrics_auth_test.go)
- [x] Serve additional literal GET handlers on the metrics listener with TLS and per-path Kubernetes authorization. [Upstream](test/integration/envtest_metrics_filter_test.go) · [Shared](test/conformance/metrics_extra_test.go) · [Native](pkg/metrics/metrics_handlers_test.blood)
- [ ] Support arbitrary authentication filters, unrestricted HTTP handlers and profiling endpoints.
- [x] Correlate object and managed typed callback logs with distinct attempt IDs, application fields and outcomes, using a bounded structured sink. [Upstream](test/integration/envtest_reconcile_logs_test.go) · [Shared](test/conformance/reconcile_logs_test.go) · [Shared](test/conformance/typed_reconcile_logs_test.go)
- [x] Choose log destinations and fields per request or stage. Derive child loggers with the same attempt ID. [Guide](docs/observability.md#choose-a-destination-per-attempt) · [Native](pkg/log/log_constructor_test.blood) · [Shared](test/conformance/log_constructor_test.go)
- [x] Select a per-key plan for each managed typed attempt on standard and concurrent queues. [Shared](test/conformance/typed_log_constructor_test.go) · [Native](pkg/controller/typed_log_constructor_test.blood)
- [ ] Accept arbitrary logger implementations across all runtime components.

## Tests and development tools

Compare the [fake client](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/client/fake) and [envtest](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/envtest).

- [x] Test offline CRUD, status isolation, indexes, label and field selection, finalizers, merge and JSON patches, collection deletion and dry runs. [Upstream](test/integration/offline_fake_test.go)
- [x] Generate names on fake creates, retry collisions and publish the stored name to readers and watchers. [Guide](docs/fake.md#create-objects-with-generated-names) · [Upstream](test/integration/fake_generated_test.go)
- [x] Script API failures and precise call sequences in Blood. [Native](pkg/client/fake/api_script_test.blood)
- [x] Run both implementations against a real local API server and etcd using a Go envtest harness. [Live](test/integration/envtest_test.go)
- [x] Generate typed Blood projections from supported CRD schemas and build a standalone operator. [Generator](cmd/crdgen/) · [Build test](scripts/test-standalone.sh)
- [x] Watch future changes to a fake collection across clients, including status, finalizers and collection deletion. [Upstream](test/integration/fake_watch_test.go) · [Native](pkg/client/fake/api_fake_watch_test.blood)
- [x] Accept field-manager options on ordinary fake writes, including dry runs and status. [Upstream](test/integration/fake_field_owner_test.go) · [Native](pkg/client/fake/api_fake_field_owner_test.blood)
- [x] Apply strategic patches to explicitly registered fake resources, with version checks and watch events. [Upstream](test/integration/fake_strategic_test.go) · [Native](pkg/client/fake/api_fake_strategic_test.blood)
- [x] Opt into fake apply ownership, conflicts, force, omission, preview and distinct status fields for unstructured objects. [Upstream](test/integration/fake_apply_test.go) · [Live](test/integration/envtest_apply_test.go) · [Native](pkg/client/fake/api_fake_apply_test.blood)
- [x] Test scaling on four workload kinds, Pod eviction and ServiceAccount token responses in the fake. [Upstream](test/integration/fake_subresources_test.go) · [Native scale](pkg/client/fake/api_fake_scale_test.blood) · [Native virtual resources](pkg/client/fake/api_fake_subresource_test.blood)
- [x] Opt in to returned FieldsV1 ownership for fake apply and named updates, including separate status entries. [Upstream](test/integration/fake_managed_fields_test.go) · [Native](pkg/client/fake/api_fake_managed_fields_test.blood)
- [x] Merge nested fake apply lists by one declared key, including conflicts, omission, shared ownership and FieldsV1 selectors. [Upstream](test/integration/fake_apply_lists_test.go) · [Live](test/integration/envtest_apply_lists_test.go) · [Native](pkg/client/fake/api_fake_apply_lists_test.blood)
- [x] Own composite list rows and scalar set members independently, with generated CRD rules and matching field selectors. [Upstream](test/integration/fake_apply_collection_test.go) · [Live](test/integration/envtest_generated_collections_test.go) · [Native](pkg/client/fake/api_fake_apply_collection_test.blood)
- [x] Apply structural spec defaults in handwritten or generated fakes, including nullable fields and nested arrays. Compare value and ownership changes with Kubernetes. [Native](pkg/client/fake/api_fake_defaults_test.blood) · [Live](test/integration/envtest_generated_defaults_test.go)
- [x] Replace or clear a keyed list and replace a nested map with raw `$patch` directives. Optionally keep the seeded generation fixed when spec changes. [Upstream](test/integration/fake_strategic_replace_test.go) · [Native](pkg/client/fake/api_fake_generation_test.blood)
- [x] Delete a nested map with `$patch` and combine that change with independent list ordering, row deletion and nested replacement. [Upstream](test/integration/fake_strategic_directives_test.go) · [Native](pkg/client/fake/api_fake_strategic_delete_test.blood)
- [ ] Model all admission defaults, system field ownership and every strategic directive in the fake.
- [x] Share a tracker across independent fake-client sessions and tasks, including revisions, watches and isolated client wrappers. [Upstream](test/integration/fake_tracker_test.go) · [Native](pkg/client/fake/api_fake_tracker_test.blood)
- [x] Inject scoped fake responses for typed objects, writes, status, subresources and paginated lists without changing the tracker. [Upstream](test/integration/fake_interceptor_test.go) · [Native](pkg/client/fake/api_fake_interceptor_test.blood)
- [x] Supply an authoritative object store for fake CRUD, status changes and watch admission. Validate commits and publish watch events across client sessions. [Upstream](test/integration/fake_custom_tracker_test.go) · [Blood](pkg/client/fake/api_fake_custom.blood) · [Tests](pkg/client/fake/api_fake_custom_test.blood)
- [x] Combine custom storage with field ownership, forced apply, status, scale, eviction and token requests. A rejected write leaves the original owners and watch stream intact. [Upstream apply](test/integration/fake_custom_apply_test.go) · [Upstream subresources](test/integration/fake_custom_subresources_test.go) · [Native apply](pkg/client/fake/api_fake_custom_apply_test.blood) · [Native subresources](pkg/client/fake/api_fake_custom_endpoints_test.blood)
- [x] Replace fake watch delivery with a provider per subscription or combine supplied events with storage changes. Route by resource and scope, propagate bookmarks and failures and interrupt readers on stop. [Upstream](test/integration/fake_custom_watch_test.go) · [Native](pkg/client/fake/api_fake_watch_source_test.blood) · [Guide](docs/fake.md#supply-watch-events-from-a-test)
- [x] Start a disposable API server and etcd with the native Blood test launcher. Install a multi-version CRD, start a manager, verify writes and clean up on normal exit, timeout or interruption. [Launcher](cmd/blood-envtest/) · [Package](pkg/envtest/) · [Test program](test/nativeclient/) · [Process tests](test/integration/native_envtest_test.go)
- [x] Install, update and remove CRDs from files or directories, wait for served versions and scope cleanup to newly created definitions. [Upstream](test/integration/envtest_manifest_install_test.go) · [Native](test/nativeclient/src/manifests.blood)
- [x] Provision separate test identities and groups before startup and verify allowed and forbidden actions with RBAC. [Common checks](test/integration/envtest_users_test.go) · [Native](test/nativeclient/src/users.blood)
- [x] Install and update local mutating and validating webhooks, rewrite Service targets and prove dry-run mutation and rejection. [Upstream](test/integration/envtest_webhook_install_test.go) · [Native](test/nativeclient/src/webhooks.blood)
- [x] Configure CRD conversion with the same test listener and CA. Round-trip a v1beta1 resource through v1 storage with v1 ConversionReview. [Upstream](test/integration/envtest_webhook_conversion_install_test.go) · [Native](test/nativeclient/src/conversion.blood)
- [x] Attach to a caller-supplied test API. Keep definitions, remove only newly created ones or explicitly clean up all installed definitions. Leaving the scope keeps the API running. [Upstream](test/integration/envtest_attach_test.go) · [Native](test/nativeclient/src/attach.blood) · [Guide](pkg/envtest/README.md#attach-to-an-existing-test-control-plane)
- [x] Issue short-lived user certificates after startup on the disposable server. Verify group membership, RBAC isolation and credential cleanup. [Upstream](test/integration/envtest_issue_user_test.go) · [Native](test/nativeclient/src/issue_user.blood) · [Guide](docs/envtest.md#add-a-user-while-the-test-server-is-running)

The offline collection test uses indexed lists and individual deletes as its oracle when selecting by field. The pinned upstream fake ignores field selectors on `DeleteAllOf`. The test documents this difference.

## Client-go and transport

These are related to [client-go REST configuration](https://pkg.go.dev/k8s.io/client-go/rest) and [streaming clients](https://pkg.go.dev/k8s.io/client-go/tools/remotecommand). Exec, attach and port forwarding are outside controller-runtime's `client.Client` interface.

- [x] Load explicit kubeconfigs, merge files, select contexts and use mounted service-account tokens. [Live](test/integration/envtest_merged_collection_test.go) · [Shared](test/conformance/service_account_test.go)
- [x] Use token files, mTLS and optional client certificate reload on new physical connections. [Upstream](test/integration/envtest_client_reload_test.go)
- [x] Use verified native HTTPS, HTTP/1.1 and opt-in HTTP/2 with separate worker sessions. [Live](test/integration/envtest_kubeconfig_server_test.go)
- [x] Fetch and follow Pod logs as a byte stream. [Live](test/integration/envtest_pod_logs_test.go)
- [x] Refresh managed watches after certificate rotation and check reusable sessions before their next request. [Upstream](test/integration/envtest_client_refresh_test.go) · [Shared](test/conformance/client_certificate_refresh_test.go) · [Native](pkg/client/config/client_certificate_refresh_test.blood)
- [x] Opt in to explicit HTTP CONNECT proxy routing for verified Kubernetes TLS sessions, including mTLS, HTTP/2 and watch reconnects. [Upstream](test/integration/envtest_kubeconfig_proxy_test.go) · [Shared](test/conformance/kubeconfig_proxy_test.go)
- [x] Authenticate to a selected HTTP CONNECT proxy with explicit Basic credentials and retain verified API TLS across reconnects. [Upstream](test/integration/envtest_kubeconfig_proxy_test.go) · [Shared](test/conformance/kubeconfig_proxy_test.go)
- [x] Tunnel verified API TLS through anonymous or authenticated SOCKS5 with proxy DNS and watch recovery. [Shared](test/conformance/kubeconfig_socks_test.go) · [Live](test/integration/envtest_kubeconfig_socks_test.go)
- [x] Tunnel API TLS through an HTTPS CONNECT proxy with independent proxy roots and DNS or IP identity. Keep API client certificates inside the tunnel. [Shared](test/conformance/kubeconfig_https_proxy_test.go) · [Live](test/integration/envtest_kubeconfig_https_proxy_test.go)
- [ ] Support credential plugins and the remaining kubeconfig transport surface. Runtime subprocesses are intentionally excluded from Blood.
- [x] Opt into native protobuf for full GET and paginated LIST of registered types, with JSON fallback and Kubernetes Status decoding. Compare 648 encodings across 324 registered versions and kinds. [Decoder](pkg/protobuf/) · [Wire cases](test/wirecontract/roundtrip_test.go) · [Live](test/integration/envtest_protobuf_test.go)
- [x] Read v1 CustomResourceDefinition and APIService resources and their lists with protobuf, including CRD schema defaults and alternatives. Full custom instances use JSON. [Guide](docs/client.md#read-api-registrations) · [Wire cases](test/wirecontract/extensions_test.go) · [Live](test/integration/envtest_protobuf_registration_test.go)
- [x] Negotiate protobuf metadata GET and LIST for built-ins and custom resources. Validate the projected type and support JSON fallback. [Live](test/integration/envtest_protobuf_metadata_test.go)
- [x] Stream framed protobuf watch events, including metadata, bookmarks and Status errors. Validate split frames and handle expired revisions in managed informers. [Wire](test/wirecontract/watch_test.go) · [Direct](test/integration/envtest_protobuf_watch_test.go) · [Managed](test/integration/envtest_protobuf_informer_test.go)
- [x] Opt into protobuf CREATE and UPDATE for registered parent resources. Validate the returned identity, preserve dry-run semantics and return conflicts without replay. [Encoder](pkg/protobuf/encode.blood) · [Wire](test/wirecontract/encode_test.go) · [Live](test/integration/envtest_protobuf_write_test.go)
- [x] Negotiate protobuf for GET, PUT and PATCH responses on discovered same-kind status and `autoscaling/v1` scale for registered parents. [Client guide](docs/client.md#choose-the-format-for-status-and-scale) · [Live](test/integration/envtest_protobuf_subresource_test.go) · [Native](pkg/client/protobuf_subresource_test.blood)
- [x] Request protobuf replies to JSON Patch, merge patch, strategic merge patch and server-side apply. Preserve the request format and dry-run options. [Live](test/integration/envtest_protobuf_patch_test.go) · [Native](pkg/client/protobuf_patch_test.blood)
- [x] Send protobuf for all seven tested create-only collections, Pod binding and eviction and ServiceAccount token requests. Check response types and accept transient results. [Guide](docs/client.md#send-create-only-requests) · [Live](test/integration/envtest_protobuf_action_test.go) · [Native](pkg/client/protobuf_action_test.blood)
- [x] Send protobuf updates for Namespace finalization, CSR approval, Pod resize and Pod ephemeral containers. Negotiate GET and PATCH replies on the latter three. [Guide](docs/client.md#use-the-parent-type-on-a-named-subresource) · [Native](pkg/client/protobuf_parent_test.blood) · [Live](test/integration/envtest_protobuf_parent_test.go)
- [ ] Load custom binary schemas or select new protobuf subresource mappings at runtime.
- [ ] Multiplex concurrent HTTP/2 exchanges on one connection.
- [ ] Provide interactive remote exec, attach and port-forward transports.

## Verification

Run `make test-native-envtest` for the native launcher and test package. Run `make test` for the project contract and `make test-envtest` for the local control-plane comparisons. See the [verification snapshot](docs/testing.md#verification-snapshot) for results by suite and the [build targets](Makefile) for focused checks. Neither suite uses a personal kubeconfig. See the [benchmark report](BENCHMARKS.md) for measurements of the two project hosts and the [live benchmark](benchmarks/LIVE.md) for the standalone operator versus the upstream manager.
