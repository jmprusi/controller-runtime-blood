# Share list and watch requests

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Set cache resync periods](#set-cache-resync-periods)
- [Set manager-wide cache selectors](#set-manager-wide-cache-selectors)
- [Filter what Kubernetes sends](#filter-what-kubernetes-sends)
- [Choose projections and bookmarks per namespace](#choose-projections-and-bookmarks-per-namespace)
- [Map changes by field value](#map-changes-by-field-value)
- [Register custom indexes and event mappers](#register-custom-indexes-and-event-mappers)
- [Read the shared cache from a reconciler](#read-the-shared-cache-from-a-reconciler)
- [Start a watch from a reconciler](#start-a-watch-from-a-reconciler)
- [Route child changes to an owner](#route-child-changes-to-an-owner)

Use `--share-informers` with `manager --watch --cache` to share matching
sources within one manager. For example, both policies below watch the
same ConfigMaps and the same Person resources in `dev`.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,lab.example/v1,Person,dev,message \
  --controller=owners,lab.example/v1,Person,dev,owner \
  --map=messages,v1,ConfigMap,metadata.name,spec.configName \
  --map=owners,v1,ConfigMap,metadata.name,spec.configName
```

This opens **two watches instead of four**. Every registration still
performs discovery. Matching sources share an initial paginated list,
one stream, its resource version and any relist after expiry. Each
controller keeps its own index, cached object view, work queue, retry
budget and metrics. The policies issue separate optimistic writes and
can conflict. For a single combined write use `reconcile` instead.

The endpoint, credentials, API version, kind, namespace, selector, page
size and representation must match. For example, two controllers can use the same unfiltered
Pod stream for ownership and field matching. A Pod root with an enabled
label selector uses a separate stream. Each subscriber has room for 128
updates. If a dispatcher falls behind and fills that buffer, the producer
waits so it can deliver every update in order. A slow worker can keep
working while the dispatcher receives updates.

## Run a cache without a controller

A one-off check or a second cluster may need an informer without a
reconciler. Use `with_cache` to run the cache for the lifetime of a
callback. The callback receives a read-only `SyncedCache` after the
initial collection and its field indexes are ready.

```blood
let remote = ctrl.Config.kubeconfig(controller_runtime.Kubeconfig {
    path: "replica.yaml",
})
let maps = controller_runtime.Resource { version: "v1", kind: "ConfigMap", ns: "dev" }
let source = remote.registration(maps, "team=blue")
let options = controller_runtime.CacheOptions {
    indexes: ["data.role"], sync_timeout_ms: 30000,
}
let query = controller_runtime.CacheQuery {}
query.fields.insert("data.role", "worker")
let rows = controller_runtime.with_cache<Vec<controller_runtime.Object>>(source, options) { cache =>
    try cache.list(maps, query)
}?
```

Use a plain registration from `ctrl.Config.registration` or
`Registration.new`. Caching and watching are implicit. Worker options
such as retries and concurrency are invalid here. The synchronization
timeout covers initial collection loading after discovery. Zero selects
the 120-second default.

The registration describes one resource type. Kubernetes filters the
collection by `team=blue`. The field lookup uses a local index and makes
no API request. Use `cache.get` for one name, `cache.list` for a query
or `cache.listen` for changes. Close listeners before the callback
returns. Return owned values to use the results outside the callback.

An expired watch triggers a replacement snapshot. The last complete
snapshot stays readable during recovery. On exit the cache cancels and
joins its watch tasks. The [paired test](../test/reference/scoped_cache_test.go)
checks pagination, 150 updates, index replacement and closing a pending
watch. To let a controller use this cache for part of its lifetime,
[grant it read access](manager.md#attach-an-application-owned-cache).

## Recover after a list or watch failure

When an operator starts before its role binding takes effect, a list
may return HTTP 403. With the [default retry policy](controllers.md#list-paging-and-recovery),
that denial stops the controller. An application can opt into a recovery
loop so the same process can synchronize once permissions are available.

Create a [ReflectorObserver](../pkg/cache/reflector_recovery.blood) and
run it in a separate task. Keep the manager on the task that owns the
shutdown signals. This example uses the functions in the
[working adapter](../test/bloodclient/src/reflector_recovery.blood).

```blood
let observer = controller_runtime.ReflectorObserver.new()
defer controller_runtime.ReflectorObserver.close(move observer)
let failed = std.sync.Atomic.new(false)
scope {
    let sink = fork {
        observer.serve { event =>
            if !report_failure(event) { failed.store(true, .SeqCst) }
        }
    }
    defer std.tasks.Task.cancel(move sink)
    run_recovering_manager(endpoint, ns, observer.policy())?
}
```

Inside `run_recovering_manager`, set `manager.share_informers = true`,
assign `manager.reflector_recovery = .Some(recovery)` and set an explicit
positive `manager.cache_sync_timeout_ms`. Check `failed.load(.SeqCst)`
after the scope joins if reporting failures matter to the application.

Use watched, cached registrations with ordinary list-first startup.
Streaming initialization, legacy registrations and the separate
[watch error sink](observability.md#watch-recovery-logs) cannot be
combined with this mode. Dynamic feeds and errors within an established
watch keep their existing retry policy. A 429 while opening a watch
backs off and retries the same cursor without invoking the observer.

The observer receives a `ReflectorError` with `operation` (`list` or
`watch`), `version`, `kind`, `ns` and `code`. Server messages, credentials,
object content and cursors stay out of the callback. One task runs the
callbacks in sequence. Use `std.tasks.PoolTasks` and keep the observer
short. Waiting for the manager to make progress inside the observer
blocks recovery. Each observer accepts one serving task and queues up
to 128 requests. A full or closed queue fails the feed. A feed waits up
to five seconds for the observer to accept the report and another five
seconds for the callback to return.

Retries start with an 800 ms delay that doubles up to 30 seconds. The
runtime adds random jitter up to the current delay and respects a longer
server retry hint. Two minutes without a retry resets the delay. The
[cache sync deadline](controllers.md#set-a-cache-startup-deadline)
still bounds startup. Cancellation interrupts the wait.

The [paired test](../test/reference/reflector_recovery_test.go) checks the
order of callbacks and requests. The [live test](../test/integration/envtest_reflector_recovery_test.go)
runs a manager behind a local gateway that refuses the first list with
HTTP 403 and the first watch with HTTP 503. Each manager replaces the
snapshot, opens a new watch and patches a ConfigMap created afterwards.
The service account can list and watch the collection and patch one
named object. It cannot fetch that object directly.

## Set cache resync periods

A quiet watch may still need periodic reconciliation. A cache resync
presents an update with identical old and new objects from the local cache.
It does not request another LIST, reconnect a watch or fetch newer data.
Predicates and secondary mappings still run. A resource-version filter
alone rejects these synthetic updates.

A manager starts with periodic reconciliation off. Enable a cache policy
for **cached static watches** to inherit periods for primary and secondary
resources. The policy controls timers only. It never grants access to a
namespace, changes a selector or splits a shared watch.

This example runs request controllers for two resources in two namespaces
on a local fixture.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=maps,v1,ConfigMap,dev+prod,requests \
  --controller=roots,lab.example/v1,Greeting,dev+prod,requests \
  --cache-sync-period-ms=60000 \
  --cache-sync-period-ms=dev,0 \
  --cache-sync-period-ms=v1,ConfigMap,0 \
  --cache-sync-period-ms=v1,ConfigMap,dev,60000 \
  --cache-sync-period-ms=v1,ConfigMap,prod,inherit
```

| Resource | `dev` | `prod` |
| --- | --- | --- |
| ConfigMap | About a minute from the kind’s namespace rule | Off from the kind default |
| Greeting | Off from the manager’s namespace rule | About a minute from the cache default |

Pass a `CacheSyncPolicy` to `ctrl.new_manager`. The [SDK test](../pkg/ctrl/config_test.blood)
uses the same settings as the command above.

```blood
let defaults = Map.new<str, u64>()
defaults.insert("dev", 0)
let rows = Map.new<str, Option<u64>>()
rows.insert("dev", .Some(60_000))
rows.insert("prod", .None)
let policy = controller_runtime.CacheSyncPolicy {
    period_ms: .Some(60_000), namespaces: move defaults,
    by_kind: [controller_runtime.KindSyncPolicy {
        version: "v1", kind: "ConfigMap", period_ms: .Some(0), namespaces: .Some(move rows),
    }],
}
let manager = ctrl.new_manager(ctrl.Options { cache_sync: .Some(move policy) })?
```

For a directly constructed manager, set `manager.cache_sync` before
startup. An absent policy leaves inherited timers off. A policy with
`period_ms: .None` uses the ten-hour fallback. A zero value such as
`.Some(0)` explicitly disables a period.

Repeat `--cache-sync-period-ms` with one rule per scope. The four forms
are `MS`, `NAMESPACE,MS`, `VERSION,KIND,MS` and
`VERSION,KIND,NAMESPACE,MS`. Use `0` to disable a scope or `1` through
`86400000` for a period in milliseconds. Use `*` for remaining namespaces,
including namespaces with no objects at startup. Quote a rule containing
a wildcard to avoid shell expansion. Cluster-scoped kinds ignore namespace
defaults and reject kind-specific namespace rules. A policy accepts up to
64 kinds and 32 entries in each namespace map.

**Which rule wins?** An explicit [primary period](controllers.md#periodic-reconciliation)
or [secondary period](manager.md#revisit-a-quiet-secondary-watch) always
wins for its registration. Those periods keep their exact millisecond
timing. For inherited periods, controller-runtime distinguishes two cases.

- A kind with no namespace map inherits the manager’s namespace entries.
  A matching entry takes precedence over that kind’s period.
- A kind with its own namespace map uses its matching entry first. For an
  `inherit` entry it tries the kind period, the matching manager namespace
  and finally the cache default. An explicit empty map in the SDK bypasses
  the manager namespace entries.

With the policy enabled, an omitted cache default means ten hours. For a
positive inherited period the manager draws one interval per API version,
kind and namespace scope for that run, between 90% inclusive and 110%
exclusive of the period. It then applies a one-second minimum. A disabled
scope stays disabled even under a wildcard. Clocks wait for initial sync
and leadership before starting. Missed ticks during cache recovery
coalesce. Dynamic listeners keep their own timers.

See the [shared cases](../test/conformance/cache_sync_period_test.go) for
wildcards and leadership and the [local API comparison](../test/integration/envtest_cache_sync_policy_test.go)
for the four quiet objects above. That comparison also records the
jittered periods the pinned Go cache passes to client-go.

## Set manager-wide cache selectors

Use `Manager.default_selectors` or `ctrl.Options.default_selectors` to
filter shared informer traffic. This example caches resources labelled
`team=blue` and omits the object named `hold`.

```blood
let manager = ctrl.new_manager(ctrl.Options {
    default_selectors: controller_runtime.WatchSelectors {
        label: "team=blue", field: "metadata.name!=hold",
    },
})?
```

The label and field selectors inherit independently. For each one,
first use a namespace override, then the per-kind selector, then the
manager default. An empty value inherits. There is no explicit clear
operation. A root registration's own label constraint still applies.
Wildcard feeds exclude namespaces served by their own physical watches.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,lab.example/v1,Person,dev,message \
  --map=messages,v1,ConfigMap,metadata.name,spec.configName \
  --default-label-selector=team=blue \
  '--default-field-selector=metadata.name!=hold' \
  --watch-label-selector=messages,v1,ConfigMap,team=green
```

Here the Person watch selects blue and the ConfigMap watch selects green.
Both omit `hold`. A field selector must be valid for every kind that
inherits it. Selectors apply to paged and streaming snapshots, watches
and relists. Direct GETs and mutations keep their original scope.
Choose the cache defaults before starting the manager.

Filtered dynamic watches cannot confirm every write. Dynamic dependencies
that bypass the cache still use a live client. The manager rejects a
static cache bypass combined with default selectors. The [shared tests](../test/conformance/cache_defaults_test.go)
and [upstream comparison](../test/integration/envtest_cache_defaults_test.go)
cover independent inheritance, watch sharing and reads of excluded objects.

## Filter what Kubernetes sends

Select a root or secondary by registration name, API version and kind.
Each source can have one extra label selector and one field selector.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,lab.example/v1,Person,dev,message \
  --map=messages,v1,ConfigMap,metadata.name,spec.configName \
  '--watch-label-selector=messages,v1,ConfigMap,team in (api,web)' \
  '--watch-field-selector=messages,v1,ConfigMap,metadata.name!=old'
```

The selectors apply to every page, watch, reconnect and relist for the
source. A root's existing label selector also applies. Live reads and
writes remain unchanged. The API server determines which fields each kind
supports. Field terms accept `=`, `==` and `!=`, comma-separated, with
`\,`, `\=` and `\\` escapes in values. Quote the complete flag in the shell.

Call `manager.select_watch(name, version, kind, move selectors)?` after a
static registration, or `manager.select_dynamic_watch` for future
subscriptions. Use [`WatchSelectors`](../pkg/cache/watch_selectors.blood)
with `label` and `field` strings. A cache miss on such a feed only tells
you the object is absent from the selected set. Verify absence before
performing cleanup. Use `--cache-selector` to filter an individual
count query locally while keeping the full feed.

For a [selected set](manager.md#watch-selected-namespaces) of namespaces, override
one or both selectors on a static source. Here both namespaces require
the sample controller's enabled label. Development selects team blue and
staging selects team gold. Only staging excludes the name `hold`.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,v1,ConfigMap,dev+staging,message \
  --watch-label-selector=messages,v1,ConfigMap,team=blue \
  --namespace-label-selector=messages,v1,ConfigMap,staging,team=gold \
  '--namespace-field-selector=messages,v1,ConfigMap,staging,metadata.name!=hold'
```

Use `manager.select_namespace_watch(name, version, kind, ns, move selectors)?`
after registering the source. A namespace-specific label replaces the
extra label for its kind. The field override works independently. Any
unspecified selector is inherited, and the registration's own selector
always applies. A namespace must belong to the selected set. Duplicate
overrides for the same dimension are rejected. Only feeds with matching
effective selectors can share a stream.

For a wildcard registration (`*`), a concrete override gives that
namespace a separate physical watch. The global watch excludes every
such namespace with a `metadata.namespace!=...` field selector. Use `*`
in the namespace override position to change just the global fallback.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  '--controller=messages,v1,ConfigMap,*,message' \
  '--namespace-label-selector=messages,v1,ConfigMap,*,team=blue' \
  --namespace-label-selector=messages,v1,ConfigMap,staging,team=gold
```

This watches team gold in staging and team blue everywhere else.
Each dimension inherits independently from the kind's selectors. A split
wildcard supports up to 32 concrete overrides on a static source and
requires a shared informer cache. Cached lists combine the feeds. Use
a concrete namespace to attach a listener to one feed. The
[live comparison](../test/integration/envtest_namespace_filters_test.go) checks
both server selectors and object changes across the filter boundary.

## Choose projections and bookmarks per namespace

`--default-strip-managed-fields` removes managed fields from shared cache
objects by default. To retain them for a particular kind, set
`--retain-managed-fields=CONTROLLER,API_VERSION,KIND`. A namespace-specific
rule overrides the whole kind projection. For example, keep the full
ConfigMaps in one namespace and strip the rest.

```sh
--default-strip-managed-fields \
--namespace-transform=messages,v1,ConfigMap,dev,retain
```

Use `retain`, `strip-managed-fields`, `strip-status` or `strip-both` as the
last value. A literal `*` is the fallback for other namespaces on a wildcard
watch. Static primary, owned and mapped watches use the same split limit
of 32 as namespace selectors. Metadata-only feeds cannot strip status.
These projections never alter stored API objects or direct live reads.
The Blood methods are `retain_managed_fields`, `retain_dynamic_managed_fields`,
`set_namespace_transform` and `transform_namespace_watch`.

Ordinary shared watches request progress bookmarks by default. Set
`--default-watch-bookmarks=false`, override a kind with
`--watch-bookmarks=messages,v1,ConfigMap,true`, and override one namespace
with `--namespace-watch-bookmarks=messages,v1,ConfigMap,prod,false`.
The equivalent manager settings are `default_enable_watch_bookmarks`,
`set_watch_bookmarks`, `set_dynamic_watch_bookmarks` and
`set_namespace_watch_bookmarks`. Disabling the request still permits a
server-sent bookmark to advance the watch cursor. An explicit `--watch-list`
always requests the marker that closes the initial snapshot. Ordinary
reconnects and fallback watches use the selected policy. The [live
comparison](../test/integration/envtest_namespace_transforms_test.go) checks the
ordinary watch query and resulting cached objects in both namespaces.

### Configure a single cache projection

Use `--strip-managed-fields=CONTROLLER,API_VERSION,KIND` once per source.
In Blood call `manager.strip_managed_fields(name, version, kind)?` on a
registered stream or `manager.strip_dynamic_managed_fields(name, version,
kind)?` for future subscriptions. The [transform](../pkg/cache/cache_transform.blood)
removes `metadata.managedFields` before dispatch, indexing and caching.
It works on full objects and metadata-only feeds. It preserves any nested
template metadata. A live GET still returns the field ownership data.
A controller that reads it from the cache needs a separate unmodified feed.

This option reduces retained data. It cannot change the size of the API
response. Use `make bench-transform` to measure both modes locally.

### Project cached objects

Use `--strip-status=CONTROLLER,API_VERSION,KIND` when the controller
needs spec and metadata but never reads cached status. This drops just
the object's top-level `status`. The equivalent calls are
`manager.strip_status(name, version, kind)?` and
`manager.strip_dynamic_status(name, version, kind)?`.

A custom `Managed` implementation can also provide
`transform(resource) -> Option<fn(Object) -> str>`. Select it with
`manager.transform_watch(name, version, kind)?` or
`manager.transform_dynamic_watch(name, version, kind)?`.
The [callback example](../pkg/cache/cache_transform_callback_test.blood)
uses a policy registered with `Manager.new<TransformPolicy>()`.
The manager asks for a callback by API version and kind. It passes
each full object to that function and parses the returned JSON before
indexing, routing or caching. Managed-field removal runs first if enabled.
Live GETs and bookmarks bypass the callback.

[Transforms](../pkg/cache/cache_transform_callback.blood) preserve identity,
revision, generation, deletion state, owner references and finalizers.
Invalid output stops the feed. A custom callback has its own feed for
each controller. Matching built-in projections can share. A feed supports
either status removal or a custom callback, and both require full objects.
Use a fresh live read before making decisions that need removed fields.

### Metadata-only watches

Use `--metadata-only=CONTROLLER,API_VERSION,KIND` once per secondary kind.
This applies to mapped, owned, cached and dynamically requested resources.
For example, the following controller only needs the ConfigMap name.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,lab.example/v1,Person,dev,message \
  --map=messages,v1,ConfigMap,metadata.name,spec.configName \
  --metadata-only=messages,v1,ConfigMap
```

In Blood call `manager.watch_metadata(name, version, kind)?` after registering
the static source, or `manager.watch_dynamic_metadata(name, version, kind)?`
before a worker requests a dynamic subscription. The latter does not open a
watch by itself. A keyed controller can choose metadata for its own root.
Object callbacks require a full root. The [rollout](../examples/rollout/README.md)
example accepts `--metadata-only` to keep only ConfigMap metadata and still
read full workloads. The [requests](../examples/requests/README.md) example
uses that flag for both the root watch and its explicit GET.

Only metadata is available to indexes, event handlers and cache readers on
a projected source. To get the payload, explicitly fetch one object or
use a separate controller registration with a full-object feed. One
registration cannot declare both projections for the same kind.
The [metadata caveats](client.md#read-just-object-metadata) also apply to caches.

## Map changes by field value

Each `--map=NAME,API_VERSION,KIND,EVENT_FIELD,ROOT_FIELD` registers an
additional watch in the root's namespace. It works with or without
`--share-informers` and requires `--watch --cache`. In the example above,
changing ConfigMap `settings` schedules a fresh GET for every eligible
Person whose `spec.configName` equals `settings`. The worker checks the
cached UID against the live object before writing. The event object
never supplies a request path.

- Use dot-separated JSON object fields. Each segment accepts ASCII
  letters, digits, hyphens and underscores. A leaf can be a string or an
  array of strings. Empty strings, missing fields, other types and
  duplicate values add no keys.
- Use `[*]` to traverse arrays, as in
  `spec.containers[*].envFrom[*].configMapRef.name`. A quoted key such as
  `metadata.labels["app.kubernetes.io/name"]` selects one map entry.
  Quote the complete flag in the shell. These paths also work in cache
  indexes and dynamic watch filters. Numeric indexes and expressions are
  unsupported.
- A change checks both the old and new values. Deletion uses the cached
  values when available. A late root can match an existing event source.
  Index maintenance removes stale keys when a root changes or disappears.
- Mapping sources are unfiltered by default. Grant list and watch access for each
  kind. A namespaced controller can have up to 63 secondary sources
  across `--owns` and `--map`. Each API version and kind pair can appear
  only once per registration. Mappings attach directly to the root.

For an explicit secondary scope use
`--map-from=NAME,API_VERSION,KIND,SCOPE,EVENT_FIELD,ROOT_FIELD`. Here a
change to a cluster-scoped Node wakes matching Pods in any namespace.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  '--controller=pods,v1,Pod,*,message' \
  --map-from=pods,v1,Node,-,metadata.name,spec.nodeName
```

`SCOPE` accepts `-`, `*` or a namespace. Matching is by field value
across the chosen scopes. For namespace-local joins keep `--map`. In Blood
use `manager.map_fields_from(name, resource, paths)?` or
`manager.map_events_from(name, resource)?`. Go exposes `MapFieldsFrom`,
`MapFrom` and `IndexFieldFrom`. Grant access to both scopes explicitly.

The [integration fixture](../test/integration/informers_test.go) holds a ReplicaSet
read open while changes from the same Pod stream drive two ConfigMap
repairs. The [depth test](../test/integration/owns_test.go) runs 65 distinct
streams and expires one used by two controllers.

## Register custom indexes and event mappers

After registering the root, set `manager.share_informers = true` in
Blood or `manager.ShareInformers = true` in Go to enable sharing. For
the field mapping above, the Blood registration looks like this.

```blood
let paths = controller_runtime.FieldPaths { event: "metadata.name", root: "spec.configName" }
manager.map_fields("messages", "v1", "ConfigMap", paths)?
```

In Go, check the error returned by
`manager.MapFields("messages", "v1", "ConfigMap", "metadata.name", "spec.configName")`.
For more complex relationships supply two functions. One extracts keys
from an event and the other extracts keys from a root. Each returns zero
or more strings. An overlap schedules the root once per event.

- In [Go](../test/reference/mapping.go), call
  `manager.Map(name, version, kind, eventKeys, rootKeys)` with functions
  of type `func(*Object) []string`.
- In [Blood](../pkg/handler/mapping.blood), implement `Managed.mapping`
  to return an `EventMapper` for the requested resource and call
  `manager.map_events(name, version, kind)?`. Both callbacks have type
  `fn(Object) -> Vec<str>` and run inside the controller's dispatcher.

To maintain a separate field index, create one per kind and namespace.
Lookups return a sorted list of matching object names. Replacing an
object removes its previous memberships automatically.

| Action | [Blood](../pkg/handler/mapping_index.blood) | [Go](../test/reference/mapping.go) |
| --- | --- | --- |
| Create with a key function | `FieldIndex.new(extract)` | `NewFieldIndex(extract)` |
| Insert or replace | `index.put(obj)` | `index.Put(obj)` |
| Find matches | `index.lookup(value)` | `index.Lookup(value)` |
| Remove by name | `index.delete(name)` | `index.Delete(name)` |

### Derive index keys in code

For a field that requires computation, register a function with
`manager.index_callback(name, resource, "@controller-uid")?` in Blood.
Implement `Managed.index_keys` on a custom controller to return
`Some(extractor)` for that registration, resource and alias. The function
has type `fn(Object) -> Vec<str>`. It may return several keys. Empty
strings and duplicate values have no effect. In Go call
`manager.IndexFunc(name, resource, alias, extractor)`. The alias starts
with `@` and a DNS label, keeping it distinct from a literal field path.

Register the precise resource scope, including any selection such as
`dev+qa`. The callback sees each object's actual namespace after cache
transforms. Use the alias in `CacheQuery.fields`. A shared physical cache
keeps derived values private to the registration that defined them.

The [sample](../cmd/controller-lab/src/cache_policy.blood) counts dependents through
a single, complete controlling reference. It indexes by UID, so it can
count an older API version of the same parent. This lookup alone does
not authorize changes to the child. Use `api.controlled_by` for that.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,lab.example/v1,Person,dev,message \
  --index-controller-uid=messages,apps/v1,Deployment \
  --metadata-only=messages,apps/v1,Deployment
```

The example registers its own secondary. Do not register another
ownership or field mapping for the same kind on this controller.
`--cache-selector=messages,mode=active` further restricts the count.

## Read the shared cache from a reconciler

Enable `--share-informers --watch --cache` and choose a policy for each
controller. Here two controllers read the same ConfigMap feed. One copies
a message by name. The other counts matching ConfigMaps by team.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,lab.example/v1,Person,dev,message \
  --controller=counts,lab.example/v1,Person,dev,owner \
  --cache-value=messages,v1,ConfigMap,spec.configName,data.message \
  --cache-count=counts,v1,ConfigMap,data.team,spec.team,active=yes
```

Each of these two flags registers its own secondary mapping. Use one per named
controller and omit `--map` and `--owns` for that same source. The policy
keeps the annotation selected by `--controller` and replaces its usual
input. Both use the [field extraction rules](#map-changes-by-field-value).

- `--cache-value=NAME,API_VERSION,KIND,ROOT_FIELD,VALUE_FIELD` looks up the
  first nonempty root key by name. It copies the first nonempty string
  from the value field. A missing key, object or value clears the annotation.
- `--cache-count=NAME,API_VERSION,KIND,EVENT_FIELD,ROOT_FIELD[,FILTER,...]`
  indexes the event field. It counts each object once across all matching
  root keys and requires every [label and field filter](#watch-and-query-a-field-at-runtime)
  to match. With no matches it writes the string `"0"`.

Cached `Get` and `List` calls never contact the API server. A mapped change still triggers
a live read of the root to check its UID before a possible write. The
worker reads the cache at reconciliation time, so it can observe a newer
secondary event than the one that scheduled the work. The
[shared-reader fixture](../test/integration/cache_reader_test.go) checks that
behavior with two indexes on one Pod stream and one blocked worker.

### Reader API

In Blood set `Predicate.use_cache_reader = true` and implement
`Reconciler.reconcile_cached`. In Go set `Controller.DesiredCached` in
place of `Desired`. The dispatcher schedules each eligible root addition
or change. For static sources, register mappings, ownership links and
queryable fields before starting the manager. For dynamic sources,
[request watches and indexes during reconciliation](#watch-and-query-a-field-at-runtime).

| Operation | [Blood](../pkg/cache/reader.blood) | [Go](../test/reference/reader.go) |
| --- | --- | --- |
| Index a static source | `manager.index_field(name, resource, path)?` | `manager.IndexField(name, version, kind, path)` |
| Index a requested dynamic source | `reader.index_field(resource, path)?` | `reader.IndexField(resource, path)` |
| Read selected UIDs and versions together | `reader.revisions(resource, names)?` | `reader.Revisions(resource, names)` |
| Read by name | `reader.get(resource, name)?` | `reader.Get(resource, name)` |
| List matches | `reader.list(resource, query)?` | `reader.List(resource, query)` |

Each reader sees only the root and secondaries registered for its
controller, including their namespace and watch filters. A missing name
returns `None` in Blood or `nil, nil` in Go. An unregistered resource or
unindexed field is an error. Each shared feed maintains the union of
requested indexes. `CacheQuery` combines exact label and field requirements
with AND. An empty query returns all visible objects. Results are detached
copies in key order. All-namespace sources accept either a specific
namespace or `*` when listing. Supply a concrete namespace for `get`,
`revisions` and `count_matches` on namespaced sources. The revision
lookup returns a map with missing names omitted and copies no payloads.

Set `CacheQuery.limit` to cap the number of matching objects returned by
`list` or `list_through`. The default of zero returns every match. Labels
and indexed fields are evaluated before the limit, and all selected
namespaces share one budget. Every requested scope must be registered,
even when the first namespace fills the result.

```blood
let query = controller_runtime.CacheQuery { limit: 2 }
query.labels.insert("tier", "frontend")
let rows = reader.list(resource, query)?
```

The limit bounds detached results. The reader can still inspect the index
and evaluate more candidates. It has no continuation token. A bypass read
still fetches the relevant pages before local filtering. Use the
[API client's list options](client.md#read-a-complete-collection) to control
server pagination. `count_matches` continues to count the full selection.

`--cache-selector=NAME,SELECTOR` adds a label selector to a static or
dynamic count policy. Quote selectors containing spaces or parentheses,
for example `'--cache-selector=counts,env in (dev,test),!paused'`. It
combines with exact filters. In Blood set
`query.selector = .Some(controller_runtime.LabelSelector.parse(text)?)`.
Selectors support existence, absence, equality, inequality, set membership
and integer comparisons.

Each call reads one consistent version of one feed. During a relist the
previous snapshot stays readable until all replacement pages and indexes
are ready. Separate calls can observe different versions. Writes become
visible through list and watch events. Reader-enabled feeds retain a
shared object view in addition to the dispatchers' local routing state.

### Read selected values without copying the object

When a controller needs only a name, revision or small application value,
use `reader.project` or `reader.project_list`. Each callback reads the
cached object directly and returns an owned value. For example, collect
the names of selected ConfigMaps in a single namespace.

```blood
fn cached_name(obj: controller_runtime.Object) -> str {
    obj.metadata.name.clone()
}

let name = reader.project<str>(resource, "demo", cached_name)?
let names = reader.project_list<str>(resource, query, cached_name)?
```

For arbitrary resources, the cached payload lives in `obj.raw`. The
`data` map belongs to the dedicated ConfigMap decoder. A generic informer
can leave that map empty even on a ConfigMap. To read a payload field
without copying its siblings, start with `std.json.Cursor.new(obj.raw)`.
The [projection example](../test/bloodclient/src/cache_projection.blood)
extracts `data.message` this way. A metadata-only watch cannot supply
fields it never received.

The same methods work with the `SyncedCache` received by a
[standalone cache callback](#run-a-cache-without-a-controller) and with
an [`AttachedCache` borrowed by a worker](manager.md#attach-an-application-owned-cache).
They preserve the owner's namespace and index restrictions. A projection
does not start a new watch or request access to a live client.

The first call returns `.None` on a miss. The second uses the same
field indexes, label selectors, namespace rules and result limit as
`reader.list`. The query still needs candidate keys and storage for the
result values. A projection does not change the objects stored by the
feed or reduce the size of the Kubernetes response.

Use a noncapturing function with a result that implements `std.Storable`.
A view of the borrowed object cannot escape into the result. The function
runs under the cache lock, so keep it short and do any I/O after the call
completes.
Use `get` or `list` when you need a whole detached object for a mutation.
The [local API comparison](../test/integration/envtest_cache_projection_test.go)
reads the same fields with upstream `client.UnsafeDisableDeepCopy` and
checks that the lookups add no API requests.

## Start a watch from a reconciler

With `--watch --cache --share-informers`, choose `--watch-value` to
look up an object by name or `--watch-count` to count matches by name or field.
Use one cache policy per controller. Both start watching a resource the
first time an eligible root has a nonempty key.

`--watch-value=NAME,API_VERSION,KIND,ROOT_FIELD,VALUE_FIELD` uses the
first nonempty string from the root field as the object name.
This example starts with just the Person list and watch.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,lab.example/v1,Person,dev,message \
  --watch-value=messages,v1,ConfigMap,spec.configName,data.message
```

When a Person first refers to `settings`, the reconciler requests a
ConfigMap informer for `dev`. The manager discovers the collection, lists
it and watches from the list's resource version. The worker can process
other roots while the list loads. It leaves the existing annotation
untouched until the cache can distinguish a missing ConfigMap from a
pending list.

Once the list is complete, the manager schedules a UID-checked live read
of each waiting root, including those whose ConfigMap was absent. The
policy copies `data.message` or removes the annotation on a confirmed
miss. Updates to `settings` wake only its subscribers. Changing the
reference moves the subscription. Removing the reference clears the
annotation and unsubscribes the root. Roots without a UID are skipped.

### Wait for the cache to observe a write

The cache normally returns its current snapshot immediately. Set
`manager.read_your_writes = true` or use `--read-your-writes` on a
shared watch manager when a callback must observe its own writes.

```sh
.build/greeting 8001 dev --watch --read-your-writes --confirm-child=get \
  --reconcile-timeout-ms=5000
```

The Greeting example still checks live ownership before a write.
`--confirm-child=get` then checks the cached child before reporting Ready.
`--confirm-child=list` finds it in the local collection instead. Each check
verifies the owner, message and deletion state. A mismatch requests a
100 ms requeue. The confirmation option and the consistency setting are
independent. A matching message alone can come from an older revision.

For a smaller cache, use `--confirm-child=metadata-get` or
`--confirm-child=metadata-list`. The sample checks the message and owner
in the full live GET or mutation response. It requires the cached metadata
to have the very same UID and resourceVersion, the correct controller and
no deletion timestamp. A newer revision can contain different data, so it
also triggers a recheck. `--confirm-child=transform-get` and
`--confirm-child=transform-list` use a status-stripping transform and
check the cached message directly.

Use `--confirm-child=dynamic-get` or `--confirm-child=dynamic-list` to
start the ConfigMap watch on demand. A new subscription schedules its
first confirmation after the initial snapshot. Subsequent writes use
the same cache barrier as a declared watch. The [live comparison](../test/integration/envtest_consistency_test.go)
uses a lazy informer in the upstream manager.

The reusable `api.ensure_controlled_object(...)` helper returns the
`ChildOutcome` and an optional checked object. The object comes from a
successful create or patch response, or the live read when there is no
change. This avoids a follow-up GET. Use `ensure_controlled` if the
outcome alone is sufficient.

- A cached Get waits for earlier writes to its key. A cached List waits
  for earlier writes on its entire physical feed, even when filtered.
  Revision lookups wait for the requested names. Counts follow List.
- The wait includes writes already in flight. Newer writes cannot extend
  an existing wait. A completed write needs a positive decimal revision
  that fits in a signed 64-bit integer. The default mode accepts opaque
  resource versions as before.
- The informer publishes a real event or an entire replacement snapshot
  before releasing readers. A bookmark or a partial list cannot do this.
  A delete with a UID precondition can also finish on a matching tombstone.
  Failed writes and dry runs impose no new wait.
- Cancellation and reconciliation deadlines interrupt these waits. A
  selector can hide a write, so set a deadline when using filtered caches.
  Each feed reserves up to 4,096 outstanding writes, unobserved keys and
  pending UID deletes in total. At capacity the next tracked write fails
  locally before mutation.

```blood
let current = reader.without_read_your_writes().get(resource, name)?
op.disable_read_your_writes = true
let reply = api.execute(op, body)?
```

The first line reads the same cache without waiting. The operation option
excludes that write from subsequent waits. For a higher-level helper,
wrap just the desired calls in `api.without_read_your_writes<...> { mut scoped => ... }?`.
The Go equivalents are `CacheReader.WithoutReadYourWrites()` and
`OperatorClient.WithoutReadYourWrites()`.

Consistency covers registered full-object, transformed and metadata-only
feeds and status writes through the manager's worker client. Updates,
patches and apply through a subresource that returns the parent type or
an `autoscaling/v1` Scale advance the parent barrier. Virtual creates
such as eviction and token requests are excluded. Consistency also
covers synced, unfiltered dynamic feeds requested by the same controller.
A static feed takes precedence. Retiring a dynamic feed wakes blocked
readers with a retryable `DynamicFeedRetired` error. A late response
cannot advance the replacement feed's revision. Cold or filtered dynamic
feeds and direct live reads bypass the barrier.

On a tracked feed a named delete without an explicit UID first waits
for earlier writes, then pins the cached UID. A missing or ambiguous
identity fails locally. The API request includes the pinned UID and
any supplied revision, protecting a replacement with the same name.
Collection deletes on a tracked feed are rejected. Use a list and
individual deletes, or disable consistency for that operation.
Direct clients and dry runs keep their original wire behavior.

With metrics enabled, `controller_runtime_client_consistency_wait_duration_seconds`
records each physical cache barrier, including a read that ultimately
finds no object. The labels are `operation="get"|"list"` and
`result="success"|"timeout"|"error"`. A series appears on its first
observation. Bypassed reads produce no samples.

The [live test](../test/integration/envtest_consistency_test.go) holds back a
real Kubernetes watch while a repair succeeds. Upstream tracks typed,
unstructured and metadata operations separately. With typed writes and
a metadata cache it opens an additional typed watch and the sample must
retry stale metadata. The reference host and Blood track one projection
per physical feed and wait on the existing metadata watch. All three
withhold Ready until the repair reaches the metadata cache.

### Choose cached or live reads per kind

Inside a worker, use `reader.read_through(mut api, resource, slot, name, root)?`
to read a named dependency. The result is `Pending`, `Missing` or
`Present { obj }`. The Go counterpart is `CacheReader.ReadThrough`.

1. An existing static source uses that cache and its exact scope, filters
   and projections. A cache miss stays a miss. The static watch determines
   which changes enqueue the root.
2. An unwatched kind starts a scoped dynamic subscription. The call
   returns `Pending` until sync, then the current object or `Missing`.
3. For an otherwise unwatched kind, opt in to live GETs with
   `manager.bypass_cache("jobs", "v1", "Secret")?` or Go `BypassCache`.
   Use the API client supplied to the worker. A live read creates no
   watch and gets no cache filters. RBAC must permit the GET.

4. For an unfiltered full-object static source, explicitly enable
   `manager.bypass_static_cache("jobs", "v1", "Job")?` or Go
   `BypassStaticCache`. The informer still queues events. A separate
   `reader.get` or `reader.list` still reads the snapshot. Metadata-only,
   transformed, stripped and selector-filtered feeds reject this option.

For a collection use
`reader.list_through(mut api, resource, slot, query, root)?` or
`CacheReader.ListThrough` in Go. In Blood, `None` means initial sync is
pending or the worker UID is stale. `Some([])` is a confirmed empty
snapshot. A dynamic collection wakes the subscriber on any membership
change or update. Live bypass uses scoped, paginated LISTs. Query
filters apply locally and results are sorted by key. Live static queries
require registered field paths and cannot run callback indexes.

The reader checks the concrete namespace and current worker UID. A
cluster dependency still needs its explicit grant. Moving a slot retires
the old automatic subscription without disturbing manual watches.
The [keyed example](../examples/requests/src/main.blood) can exercise both
dynamic and live reads on a disposable API server.

```sh
.build/requests 8001 v1 Pod dev --watch --read-dependency=v1,ConfigMap,settings
.build/requests 8001 v1 Pod dev --watch --read-dependency=v1,ConfigMap,settings \
  --bypass-cache=v1,ConfigMap
.build/requests 8001 v1 Pod dev --watch --list-dependency=v1,ConfigMap
.build/requests 8001 v1 Pod dev --watch --list-dependency=v1,Pod \
  --bypass-static-cache=v1,Pod
```

The [RBAC and traffic tests](../test/integration/envtest_read_through_test.go)
compare named and collection reads with the upstream manager's lazy
informers and `client.CacheOptions.DisableFor`.

### Register a resource at runtime

A custom cached reconciler can choose a resource during reconciliation.
Call `reader.watch_object(resource, name, root)?` in Blood or
`reader.WatchObject(resource, name, root)` in Go. Pass the current root
and a resource in its namespace, or a previously authorized cluster-scoped
kind. Use a resource type trusted by your
controller, since the manager's credentials authorize the list and watch.

For example, inside a Blood `reconcile_cached` callback with a nonempty
`config_name`, the following code waits for the ConfigMap cache without
occupying a worker during discovery.

```blood
let resource = controller_runtime.Resource {
    version: "v1", kind: "ConfigMap", ns: root.metadata.ns.clone(),
}
if !reader.watch_object(resource, config_name, root)? {
    return controller_runtime.ReconcileResult { changes: Vec.new<controller_runtime.Annotation>() }
}
let config = reader.get(resource, config_name)?
```

- A false result means the worker should return without writes. The
  manager schedules the next attempt after initial sync. A stale root
  also gets a false result and cannot register a new dependency.
- When a nonempty name returns true, use the same reader for cached
  `Get` or `List`. The name controls which changes wake this root.
  The cache contains the whole namespaced collection.
- Each root can watch multiple names and fields together for a resource.
  The single-name and single-field calls replace the unnamed set. Use
  `watch_set` for several dependencies together or use separate named
  slots. Deletion, loss of eligibility and UID replacement remove all
  subscriptions for that root.

Up to 32 distinct dynamic sources can run concurrently per manager. Matching dynamic
requests share discovery, list, watch and cache across controllers with
the same endpoint, credentials, page size, projection, selectors and
compatible transform. Static feeds remain separate.
A controller cannot request one of its own static sources dynamically.

Readiness drops during initial sync and relisting after HTTP 410. The
previous complete snapshot remains readable during relist. A discovery
or list failure on an active source stops the manager. The [integration tests](../test/integration/dynamic_test.go)
check two subscribers on one stream, independent progress in different
namespaces and shutdown during a blocked relist.

### Subscribe to a cluster-scoped dependency

An operator can opt into a cluster-scoped kind for a particular registration.
The normal `--watch-value` and `--watch-count` remain namespace-local.
The cluster variants use the same fields, filters and slots. This example
writes a Node's zone to each enabled ConfigMap that names it in `data.node`.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,v1,ConfigMap,dev+staging,message \
  --watch-cluster-value=messages,v1,Node,data.node,metadata.labels.zone \
  --metadata-only=messages,v1,Node
```

To count Nodes in the zone named by each ConfigMap, replace the value
policy with `--watch-cluster-count=messages,v1,Node,metadata.labels.zone,data.zone`.
A cluster-scoped root can also watch another cluster-scoped kind.

In a Blood manager, call `manager.allow_dynamic_cluster("messages", "v1", "Node")?`
before adding dynamic options for that kind. The Go method is
`AllowDynamicCluster`. In the callback, use `Resource { version: "v1",
kind: "Node", ns: "" }` with the usual `watch_object` or `watch_set`
methods. Discovery must confirm the target is cluster-scoped.
Only the registered controller receives the grant. Kubernetes still
enforces RBAC. A grant starts no traffic by itself and cannot enable
all-namespace reads of a namespaced kind.

The [API-server test](../test/integration/envtest_dynamic_cluster_test.go) grants
Node list and watch only. It checks rebinding and replacement with the same
name while two namespaces share a Node and retain independent root keys.

### Subscribe to a complete collection

Use `--watch-collection-count=CONTROLLER,API_VERSION,KIND` to count a
whole kind in the root's namespace. For a cluster-scoped dependency, use
`--watch-cluster-collection-count`. Append `,limit=2` to either option
to count at most two locally matching objects. Zero or an omitted limit
counts the full collection. A confirmed empty collection produces
`0`. The worker leaves the annotation untouched while the first snapshot
is loading.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,lab.example/v1,Person,dev,message \
  --watch-collection-count=messages,v1,ConfigMap \
  --cache-selector=messages,mode=active
```

The [Blood API](../pkg/cache/dynamic_collection.blood) subscribes before
reading, so a change cannot fall between a cache read and registration.

- `reader.watch_collection(resource, slot, root)?` reports readiness.
- `reader.read_collection(resource, slot, query, root)?` returns `None`
  for a pending snapshot or stale root, and `Some(rows)` after sync.
  `query.fields` registers the required indexes. Local filters restrict
  the returned rows. Any member can trigger another callback, including
  an object that just stopped matching.
- `reader.read_object(resource, slot, name, root)?` returns `Pending`,
  `Missing` or `Present { obj }`. An empty name detaches the slot and
  returns `Missing`.

An empty slot selects the unnamed subscription. During a relist, reads
use the previous complete snapshot until its replacement is ready.

### Watch and query a field at runtime

`--watch-count=NAME,API_VERSION,KIND,EVENT_FIELD,ROOT_FIELD[,FILTER,...]`
counts distinct secondary objects matching any root key and all supplied
filters. This example counts active production ConfigMaps whose
`data.team` matches one of a Person's `spec.teams`. It writes the count
to the Person's message annotation.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=counts,lab.example/v1,Person,dev,message \
  --watch-count=counts,v1,ConfigMap,data.team,spec.teams,active=yes,field:data.stage=prod
```

Both count policies accept the same comma-separated filters.

- `KEY=VALUE` requires an exact label match. An empty value still requires
  the label to be present.
- `field:PATH=VALUE` requires an exact string match on another indexed
  field. A string array matches if it contains the value. Use a nonempty
  value and a distinct path for each filter. The event field is already
  matched against the root keys.

An empty set of root keys unsubscribes and gives a count of zero.
While the first list is pending, the policy leaves the annotation alone.
Once synced, a change wakes roots matching the old or new field values.
This includes changes to labels or secondary filters alone. A deletion uses the cached values.
A root that matches several keys receives one notification per event.

In a custom reconciler, call `reader.watch_field(resource, path, keys, root)?`
in Blood or `reader.WatchField(resource, path, keys, root)` in Go.
The call creates the watched index and returns the same readiness flag
as a name subscription. Keys are exact, nonempty strings. A field can
contain a string or an array of strings.

To filter further, add another index to the requested dynamic source.
For example, the following Blood code watches changes for the blue team
and lists only its production ConfigMaps.

```blood
if !reader.watch_field(resource, "data.team", ["blue"], root)? {
    return controller_runtime.ReconcileResult { changes: Vec.new<controller_runtime.Annotation>() }
}
reader.index_field(resource, "data.stage")?
let query = controller_runtime.CacheQuery {}
query.fields.insert("data.team", "blue")
query.fields.insert("data.stage", "prod")
let matches = reader.list(resource, query)?
```

Adding a query index leaves event routing unchanged. Repeating the same
request reuses the index. The first request indexes objects already in
the cache and all later updates. Indexes stay with the shared source
until eviction. The [mixed subscription test](../test/integration/dynamic_fields_test.go)
adds one field to a running name watch and another during a relist.
Both are available on the replacement snapshot without a separate API request.

### Combine names and field queries

Add any number of `name:ROOT_FIELD` and `match:EVENT_FIELD=ROOT_FIELD`
clauses to `--watch-count`. For example, count active ConfigMaps that
belong to any of the Person’s teams, appear by name in `spec.configs`,
or serve a region in `spec.regions`.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=counts,lab.example/v1,Person,dev,message \
  --watch-count=counts,v1,ConfigMap,data.team,spec.teams,name:spec.configs,match:data.region=spec.regions,active=yes
```

Each root field can contain a string or an array. Repeated clauses merge
their keys. Empty fields contribute no keys. The label and `field:`
filters apply to **every** match, including names. A filter cannot reuse
a routing field, including `metadata.name` when a name clause is present.
The order of clauses and filters does not matter. These extra routing
clauses are available only on the dynamic count policy.

For a custom reconciler, pass all desired dependencies for a root and
resource in one call. In Blood, the equivalent of a two-name watch with
two field queries looks like this.

```blood
let set = controller_runtime.WatchSet { names: ["defaults", "overrides"] }
set.fields.insert("data.team", ["blue", "green"])
set.fields.insert("data.region", ["west"])
if !reader.watch_set(resource, set, root)? {
    return controller_runtime.ReconcileResult { changes: Vec.new<controller_runtime.Annotation>() }
}
let count = reader.count_matches(resource, set, controller_runtime.CacheQuery {})?
```

Go exposes `WatchSet{Names: []string{...}, Fields: map[string][]string{...}}`,
`reader.WatchSet(resource, set, root)` and
`reader.CountMatches(resource, set, filters)`. The count reads one cache
snapshot and counts each distinct object once, without fetching or copying
matching objects. Register any extra filter indexes before counting.
If the set becomes empty, unsubscribe and use zero directly, since the
last unsubscribe can retire the cache.

A replacement takes effect atomically. Invalid names or paths leave the
previous set in place. Reordering keys or adding duplicates preserves
queued notifications. A changed set invalidates notifications queued for
its previous version. Matching a name and multiple fields still wakes the
root just once per event. The [shared tests](../test/conformance/dynamic_subscriptions_test.go)
exercise these routes, changes to filters, partial replacement and relisting.

### Independent subscriptions

Use separate slots when two parts of one operator update dependencies
independently. `reader.watch_object_slot(resource, slot, name, root)?`,
`watch_field_slot(resource, slot, path, keys, root)?` and
`watch_set_slot(resource, slot, set, root)?` each replace one DNS-label
slot. An empty set or `reader.unwatch_slot(resource, slot, root)?`
detaches only that slot. The unnamed set can coexist with named slots.
One event that matches several slots queues the root once.

For `--watch-count`, add `slot:SLOT:name=ROOT_FIELD` or
`slot:SLOT:EVENT_FIELD=ROOT_FIELD` clauses. Use each slot once. The count
is the filtered union with duplicates removed. Large fan-outs are processed
in batches, allowing other work and cancellation between batches.

### Automatic eviction

The last unsubscribe cancels discovery, listing, relisting or the open
watch for that source. The manager releases the slot immediately and
removes the source from readiness checks. Other controllers and static
informers continue running. An in-flight reconciler that already obtained
the cache can finish reading it.

Changing the watched name, field or keys on the same root keeps the existing stream.
Replacing the root UID drops the old subscription. If another subscriber
still needs the source, it keeps the watch and cache alive. Otherwise
the next request starts from fresh discovery and a new list. Events from
the retired watch cannot populate its replacement.

The [eviction test](../test/integration/eviction_test.go) checks two controllers
sharing a watch, cancellation during a blocked relist, and reuse across
34 namespaces in one manager process.

## Route child changes to an owner

Use one `--owns=NAME,API_VERSION,KIND` per link, starting with the
controller's immediate child. This example watches a Deployment, its
ReplicaSets and their Pods in `dev` on a disposable test API.

```sh
.build/controller-lab manager 8001 --watch --cache --workers=2 \
  --controller=apps,apps/v1,Deployment,dev,message \
  --owns=apps,apps/v1,ReplicaSet \
  --owns=apps,v1,Pod
```

When a Pod changes, the controller looks up its ReplicaSet in memory
and follows the ReplicaSet's controller reference to the Deployment.
Each link must match the configured API version, kind, namespace, name
and UID. A move between owners schedules both affected Deployments.
The worker reads the Deployment again and checks its UID before applying
the policy. This protects a replacement Deployment that reused the name.
Only the root can be patched. The sample `message` policy removes its
annotation when `spec.message` is absent, as it is on a standard Deployment.

The root selector still applies. By default child lists and watches include **all**
objects of those kinds in the same namespace, even without the enabled
label. Allow list and watch access to each child kind and account for
the memory needed to cache them. A controller has room for 63 secondary
kinds across ownership and field mappings. The short form `--owns`
requires a namespaced root, `--watch` and `--cache`.

Use `--owns-from=NAME,API_VERSION,KIND,SCOPE[,PARENT_VERSION,PARENT_KIND]`
to set the child's scope explicitly. This supports a cluster-scoped owner
and a child that is cluster-scoped (`-`) or namespaced. A namespaced parent
must be watched in every namespace selected for its children. The manager
looks up each parent in the child's namespace or at cluster scope as
appropriate. Discovery verifies the declared scopes.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=nodes,v1,Node,-,message \
  --event-filter=nodes,labels --metadata-only=nodes,v1,ConfigMap \
  --owns-from=nodes,v1,ConfigMap,dev+qa
```

The [live test](../test/integration/envtest_cluster_owner_test.go) compares
this setup with upstream `Owns`. Two ConfigMaps have the same name in
different namespaces. Moving one child schedules both the previous and
new Node. In Blood use `manager.owns_from(name, child, .None)?` for the
last parent or `.Some(parent)` for an explicit branch. Go exposes
`OwnsFrom(name, child, parent)` with `nil` for the default.

By default only a reference with `controller: true` routes the event.
After declaring a child with `--owns` or `--owns-from`, add
`--match-every-owner=nodes,v1,ConfigMap` to also notify ordinary owners
of that child kind, matching upstream `builder.MatchEveryOwner`. In Blood
use `manager.match_every_owner("nodes", "v1", "ConfigMap")?`. Go exposes
`MatchEveryOwner`. Each reference still needs the correct identity and UID.
Moves and relists include the old and new owners. An ordinary link can
trigger reconciliation without granting permission to adopt, modify or
delete a child as its controller.

To add a sibling use `--owns=NAME,API_VERSION,KIND,PARENT_VERSION,PARENT_KIND`.
The parent must be the root or a previously declared child. For example,
after the Pod link above, `--owns=apps,v1,ConfigMap,apps/v1,Deployment`
adds a direct child of the Deployment. A subsequent three-field link
extends the most recently declared child. The corresponding API is
`manager.owns_under(name, child, parent)?` in Blood and
`manager.OwnsUnder(name, child, parent)` in Go.

A child may still point to a previous served version of its owner after
a CRD upgrade. The default requires the exact API version. To accept an
older link, add `--owner-version=messages,lab.example/v1,Greeting,lab.example/v1beta1`
if the server still serves both versions. In code, use
`manager.allow_owner_version("messages", "lab.example/v1", "Greeting",
"lab.example/v1beta1")?` or Go `AllowOwnerVersion`. Register the parent
and its watches first. Each controller can allow up to 32 such mappings.

The manager checks group, kind, plural and scope through discovery at
startup. Watch events cannot add mappings. The owner name, namespace and
UID must still match. Use `api.controlled_by(child, root)` in a callback
to honor the registration. `child.controlled_by(root)` compares versions
exactly. `api.ensure_controlled` uses the verified mappings and preserves
the existing reference when it repairs a child.

Each level has its own watch position. Initial snapshots finish before
workers run. An expired watch replaces only that level's snapshot and
compares it with the previous one, including objects that disappeared.
Readiness stays false while any level is syncing. The
[isolation test](../test/integration/owns_test.go) runs six watches across two
namespaces and checks that 128 updates during a busy read coalesce into
a single follow-up read while other keys progress.

In code, register the root first, then call
`manager.owns("apps", "apps/v1", "ReplicaSet")?` in Blood or check the
error from `manager.Owns("apps", "apps/v1", "ReplicaSet")` in Go.
Repeat for the Pod link. The manager keeps the indexes private to each
controller. You can also use an `IndexedStore` separately in your own
list/watch loop. The reverse index lets a newly eligible owner find
existing children by UID without scanning the namespace.

| Lookup | [Blood](../pkg/cache/index.blood) | [Go](../test/reference/index.go) |
| --- | --- | --- |
| Create for one resource and namespace | `IndexedStore.new(resource)` | `NewIndexedStore(resource)` |
| Insert or update | `store.put(move obj)?` | `store.Put(obj)` |
| Read by name | `store.get_view(name)` | `store.Get(name)` |
| List child names by controller UID | `store.by_controller_uid(uid)` | `store.ByControllerUID(uid)` |
| Remove from both indexes | `store.evict(name)` | `store.Delete(name)` |
