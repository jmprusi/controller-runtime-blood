# Run multiple controllers

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

Build with `make controller-lab reference`. The two binaries accept the same
`manager` command. This example watches ConfigMaps in `dev` and custom
Person resources in `staff` on a disposable API fixture. It can write
annotations on objects labeled `mirror.blood.dev/enabled=true`.

```sh
.build/controller-lab manager 8001 --watch --cache --workers=2 \
  --health-probe-bind-address=127.0.0.1:8081 \
  --controller=messages,v1,ConfigMap,dev,message \
  --controller=owners,lab.example/v1,Person,staff,owner
```

Each `--controller=NAME,API_VERSION,KIND,NAMESPACE,POLICY` adds one
independent controller. Use a unique DNS label for the name and `-` for
a cluster-scoped kind. Use `'*'` for a namespaced kind across all
namespaces, quoting the whole flag if the shell expands wildcards. The
queue, owner index and cached reads distinguish equal names in different
namespaces. A wildcard overlaps every concrete namespace for the same
kind when checking policy conflicts. Choose `message` or `owner` for the
[sample policy](controllers.md#reconcile-a-resource-kind). The manager rejects two
controllers claiming the same annotation on the same API version, kind
and namespace. It accepts 1–64 registrations. The endpoint and
[credential flags](client.md#transport-and-credentials) apply to the whole command.

- The manager discovers all static registrations before starting workers.
  A failure at this stage prevents all writes. Workers can also
  [request an informer](cache.md#start-a-watch-from-a-reconciler) after startup.
- By default each controller owns its list, watch cursor, cache, queue and retries.
  With two controllers and `--workers=2`, up to four keys can run at once.
  A watch that expires triggers a new list for that controller alone.
- Without `--watch`, the manager waits for all queues to finish one pass.
  A fatal controller error cancels its peers. The manager waits for them
  to stop and reports the failing controller's name and error. Completed
  writes remain in effect.
- For two policies that should share one watch and one combined patch,
  use `reconcile` with repeated `--controller` flags instead.

The [isolation test](../test/integration/manager_test.go) holds eight namespace
lists open until all controllers have started. They reconcile the same
32 object names in every namespace. The fixture checks the exact policy,
key and resourceVersion of each of the 256 patches.

## Set worker and timeout defaults

Give related controllers the same worker limit with `ctrl.Options`.
Use `Kind` for a core resource and `Kind.group` for other resources.
The match is case-sensitive and ignores the API version.

```blood
let limits = Map.new<str, u64>()
limits.insert("ConfigMap", 2)
limits.insert("ReplicaSet.apps", 4)
let manager = ctrl.new_manager(ctrl.Options {
    workers: 3,
    group_kind_concurrency: move limits,
    reconcile_timeout_ms: 15000,
})?
```

When you call `cluster.controller(manager, resource, options)`, the first
positive worker setting wins. The controller's own setting comes first,
then the kind, then the manager. If all three are zero the controller
uses one worker.

| Primary resource | `ctrl.ControllerOptions.workers` | Workers with the settings above |
| --- | ---: | ---: |
| `v1` ConfigMap | 0 | 2 |
| `apps/v1` ReplicaSet | 0 | 4 |
| `apps/v1` ReplicaSet | 1 | 1 |
| `apps/v1` Deployment | 0 | 3 |

The example gives every attempt 15 seconds. A positive
`ctrl.ControllerOptions.reconcile_timeout_ms` replaces this timeout.
Zero inherits the manager setting. With both unset there is no attempt
deadline. The [startup deadline](controllers.md#set-a-cache-startup-deadline)
applies separately.

A configured limit may be at most 32 workers and an attempt timeout
at most 3,600,000 ms. `ctrl.new_manager` validates the defaults, including
entries for kinds the application has yet to register.

If you construct a `Registration` directly, its worker count is already
one. To inherit the manager policy set `config.workers = 0` and call
`manager.controller_defaults.apply(mut config)` before building a
controller. Raw registrations still require a positive count at registration.
See [ControllerDefaults](../pkg/manager/controller_defaults.blood),
the [Blood tests](../pkg/ctrl/controller_defaults_test.blood) and the
[upstream comparison](../test/integration/controller_defaults_test.go),
which observes the worker gauge and the callback's deadline.

## Filter root notifications independently

With `--watch --cache` add `--event-filter=CONTROLLER,FILTER` for a
specific registration. Options are `generation`, `labels`, `annotations`
and `resource-version`. Repeat with distinct values to accept any match.
The [keyed example](operators.md#predicates-and-other-request-sources) omits the
controller name. In Blood call `config.event_filters.add("labels")?` or
implement `Predicate.filter` for custom logic.

A skipped update still refreshes the cache and mapping indexes. A later
matching event can repair drift introduced by a skipped change. Child
routes, explicit retries and scheduled checks continue to work. Filters
remain independent when two controllers share one physical watch.

## Filter a secondary watch

Use `--watch-filter=CONTROLLER,API_VERSION,KIND,FILTER` for an owned
or mapped resource. For example, watch ServiceAccount label changes
and enqueue the ConfigMaps named by the old and new annotations.

```sh
.build/requests 8001 v1 ConfigMap dev --watch --selector=watched=yes \
  '--map-request=v1,ServiceAccount,metadata.annotations["lab.example/request"]' \
  --watch-filter=requests,v1,ServiceAccount,labels
```

The four field predicates above accept creates and deletes and filter
updates. To restrict notifications by event type, use `create` (including
the initial snapshot), `update`, `delete` or `unknown-delete`. A missing
key on relist counts as both a delete and an unknown delete. An explicit
watch deletion counts only as a delete. Repeated distinct filters match
if any accepts the event. Filters only apply to static registrations.

In Blood, call `manager.watch_filter("requests", "v1", "ServiceAccount", "labels")?`
or return a callback from `Managed.watch_predicate(resource)`. In Go,
call `Manager.WatchFilter` or `Manager.WatchPredicate`. A custom predicate
must also accept the event. Inspect `ObjectEvent.delete_state_unknown`
(`DeleteStateUnknown` in Go) to distinguish relist loss. Skipped changes
still update the cache and indexes, so a later accepted event routes from
the most recent state. See the [live routing test](../test/integration/envtest_request_map_test.go).

## Revisit a quiet secondary watch

A mapped object can refer to a key the primary cache does not contain.
To check that target periodically, resync the mapping source. In this example
the controller reads the ConfigMap named in each ServiceAccount's annotation
once per minute even when no watch events arrive.

```sh
.build/requests 8001 v1 ConfigMap dev --watch --selector=watched=yes \
  '--map-request=v1,ServiceAccount,metadata.annotations["lab.example/request"]' \
  --watch-filter=requests,v1,ServiceAccount,update \
  --watch-sync-period-ms=requests,v1,ServiceAccount,60000
```

After registering the controller and its watch, call
`manager.watch_sync_period("requests", "v1", "ServiceAccount", 60_000)?`.
The [builder](builder.md) offers `builder.watch_sync_period(resource, 60_000)`.
Set the period once per controller, version and secondary kind. Choose
1 to 86,400,000 whole milliseconds. Omit the option to inherit a
[cache policy](cache.md#set-cache-resync-periods) or leave resync off.
It requires a cached static watch. For the primary resource, use
[`sync_period_ms`](controllers.md#periodic-reconciliation) independently.

Each tick presents the same cached image as the old and new object.
An `update` filter accepts this event. A `resource-version` filter alone
rejects it. The controller uses the usual request, owner or index mapping
without rewriting the cache. Missed ticks during cache recovery coalesce.
An active or delayed key keeps its deadline on the default dispatcher.
Concurrent queues receive an Add and may schedule one follow-up.

All selected namespaces on this registration share its explicit period.
Another controller using the same informer can choose a different period
or inherit a jittered period for each namespace. The [live comparison](../test/integration/envtest_secondary_resync_test.go)
checks repeated reads of a missing key, a single primary read and one LIST
and WATCH per kind. See [shared cases](../test/conformance/watch_sync_period_test.go)
for interrupted streams, busy keys and independent clocks.

## Configure a controller's worker clients

Call [`configure_client`](../pkg/manager/client_factory.blood) after
registering a controller and before starting the manager. The factory
runs once for that registration. It receives the name, primary resource,
worker count and watch and key modes. Each worker gets its own client.
The client keeps the chosen settings across timed attempts.

```blood
manager.configure_client("messages") { info =>
    controller_runtime.ManagedClientOptions {
        defaults: controller_runtime.ClientDefaults {
            ns: "dev", field_owner: info.controller.clone(), dry_run: true,
            field_validation: "Strict",
        },
        refresh_on_miss: true,
    }
}?
```

An explicit field owner or validation mode overrides its default. See
[client defaults](client.md#scope-client-defaults) for the distinction
between a patch and a dedicated Apply call. Dry run remains enabled in
nested scopes. Named requests outside the selected namespace fail before
the object request. See [client defaults](client.md#scope-client-defaults)
for LIST, delete and cluster-scoped behavior. Use `discovery_ttl_ms` to
refresh worker discovery and `protobuf` or `protobuf_writes` to override
the registration's format for worker calls.

To supply a client operation handler, implement `Managed.client_operation`
on your policy and set `intercept: true` in the factory. The hook receives
a detached object request or one LIST page after defaults and validation.
It can delegate, reject or supply a [validated reply](client.md#supply-a-response-for-an-object-operation).
A scoped operation interceptor runs first. An enabled hook without an
implementation rejects object operations. Handlers run concurrently across
workers. Avoid blocking on unrelated work or exposing request bodies in logs.

These settings apply to the API client passed to the reconciler. Informer
traffic, cache reads, linked cluster clients, background tasks and leader
election keep their own settings. Use Kubernetes RBAC to enforce permissions.
In particular, setting a worker namespace does not restrict its cache reader.

The [complete example](../test/bloodclient/src/managed_client.blood) uses
two workers. The [paired HTTP test](../test/integration/managed_client_test.go)
checks each request. The [local Kubernetes comparison](../test/integration/envtest_managed_client_test.go)
checks that dry-run patches leave stored values and revisions unchanged.

## Work across two clusters

Choose the relationship according to which cluster should drive work.

| When to reconcile | Registration | Access from the worker |
| --- | --- | --- |
| A change on either cluster can trigger a repair | Register both controllers and use `manager.link_cluster` | `api.cluster` exposes the linked cache and a live session |
| A local change needs a direct read or write elsewhere | [Attach an application-owned pool](#attach-an-application-owned-client) | `api.attached_client` borrows live sessions without starting a remote watch |

Register each watched resource with its own `Registration` and kubeconfig.
Enable `manager.share_informers` and opt in to access in each required
direction after both registrations exist.

```blood
manager.link_cluster("home", "replica")?
manager.link_cluster("replica", "home")?
```

Inside a controller, borrow a target with `let peer = api.cluster("replica")?`.
Use `peer.get(resource, name)?` or `peer.list(resource, query)?` for the
target's static snapshots, including its selectors and indexes. An unknown
scope fails locally and a synchronizing cache returns a retryable error.
Open `let session = peer.client()` for live calls and close that client
before returning. Read-your-writes tracks writes against the destination.

**A link grants access to the full credential of the target registration.**
Use a narrowly scoped service account on each side. Permissions are
one-way and do not pass through to a third cluster. Link only watched,
cached client controllers with the same election mode. With leader election
across distinct endpoints, configure `LeaderElection.config` explicitly
and use the same HTTP version on the registrations.

The [Blood example](../test/bloodclient/src/cluster_link.blood) copies
a setting between identically named ConfigMaps. Changes at either end
trigger a check. The [two-cluster comparison](../test/integration/envtest_cluster_link_test.go)
uses `manager.Add` and `cluster.New` in upstream Go. It denies both
controllers live ConfigMap GETs, forces a revision conflict, checks repair
of remote drift and verifies release of the home cluster's Lease.

### Attach an application-owned client

If an operator only reads a named remote object or writes a result, it
doesn't need to list and watch the remote collection. Open a standalone
client with that cluster's credentials and pass a pool to the registration
that needs it. Here `replica` is a `ctrl.Config` and `home` is an existing
controller with a worker client.

```blood
let remote = replica.client()?
defer controller_runtime.ApiClient.close(move remote)
let pool = remote.pool(2)?
defer controller_runtime.ApiClientPool.close(move pool)
manager.attach_client("home", "replica", pool.borrow())?
```

In the callback, use `let clients = api.attached_client("replica")?`,
then `clients.with_client` to run a request with an exclusive session.
Return a `Result` from the callback to propagate API failures. Finish
using `clients` before making another mutable call on `api`. Attachments
are available inside the owning operator or request worker. Runnables,
linked peers and standalone clients receive no grant. The
[working example](../test/bloodclient/src/attached_client.blood) reads
a ConfigMap from each cluster and writes a revision-guarded patch.

The manager accepts up to 64 controller and alias pairs. Give the alias
a DNS label distinct from the controller names. Each controller can use an
alias once. Grant the same pool to another controller explicitly if needed.

Each attachment grants the named controller access to the full credential
of the external client. Choose a narrowly scoped identity. The source
worker's namespace, dry-run settings and field owner do not transfer.
An attached session doesn't give its caller access to other attachments.
There is no remote cache, synchronization wait or election dependency.

The application owns the pool. Keep it alive until the manager has joined
its workers. It remains usable after shutdown. Each checkout reserves one
of 1 to 32 slots. Release the session before taking another checkout on
a pool that might be full.

The [HTTP comparison](../test/reference/attached_client_test.go) checks the
order of reads and writes across distinct endpoints. The [live comparison](../test/integration/envtest_attached_client_test.go)
uses two disposable API servers. It denies remote LIST and WATCH, forces
a conflict, checks preservation of a concurrent edit and runs the operator
again to verify it makes no further writes.

### Attach an application-owned cache

Use [`with_cache`](cache.md#run-a-cache-without-a-controller) when a controller should read a second cluster's cached
objects but should receive no client credentials for live calls. The
application starts the cache, waits for its initial snapshot and indexes,
then runs a callback with a `SyncedCache`. The callback can start a manager
and grant read access to a named registration.

```blood
manager.attach_cache("home", "replica", cache)?
```

Inside a worker for `home`, read the remote copy by name or query an
index configured by the cache owner.

```blood
let remote = api.attached_cache("replica")?
let row = remote.get(config_maps, "demo")?
let query = controller_runtime.CacheQuery {}
query.fields.insert("data.role", "worker")
let workers = remote.list(config_maps, query)?
```

The worker receives an `AttachedCache`. Use `get` and `list` for detached
objects or [project selected values](cache.md#read-selected-values-without-copying-the-object)
with `project` and `project_list`. All four operations stay local on a miss.
Only the owner can create listeners. The worker receives no dynamic
informer or client credentials through this grant.
Use a DNS label distinct from the controller names. Each controller can
use a cache alias once, with up to 64 grants per manager. Client and cache
grants are independent, even when they use the same alias.

A cache grant by itself does not enqueue work for `home`. Use an
[explicit source](controllers.md) to start reconciliations on changes.

The remote watch continues after the inner manager joins. It ends when
the application leaves the cache callback. The [live comparison](../test/integration/envtest_scoped_cache_test.go)
limits the remote credential to LIST and WATCH. It changes a ConfigMap
after the manager stops and checks that the original cache still updates
its field index.

## Watch selected namespaces

A plus-separated namespace selection watches only the named namespaces.
Use 2–32 different DNS labels. This command works with namespace-local
RoleBindings in `dev` and `staging`. It never needs a cluster-wide LIST
or WATCH for either kind.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers --workers=4 \
  --controller=writer,lab.example/v1,Greeting,dev+staging,greeting \
  --map=writer,v1,ConfigMap,metadata.name,metadata.name
```

In Blood set `Resource.ns` to `"dev+staging"`. The registration shares
one worker limit, queue, rate limit and set of metrics across namespaces.
Each namespace gets its own cursor and snapshot. Entries with the same
name have different `namespace/name` keys. A second controller watching
`staging+prod` can share the `staging` feed when its options match.
The manager accepts up to 4,096 distinct static feeds. The first list
of every feed must finish before the shared controllers start.

An expired cursor replaces only its own namespace. Readiness stays
false until **every** expired feed has finished relisting. Implicit
field joins and ownership stay within each namespace. Use `--map-from`
for an intentional join across scopes. The cache reader can list the
selection or a subset in `namespace/name` order. A combined result
reflects each feed's own snapshot. There is no single combined
resourceVersion. Get, count, revision lookups and live writes use a
concrete namespace.

The `operator`, `requests` and `rollout` examples enable shared caching
in watch mode. For example, `.build/greeting 8001 dev+staging --watch`
watches both namespaces. Injection with `--enqueue-key` takes a qualified
name such as `dev/frontend`. A single `reconcile` command and ordinary
Kubernetes client operations do not accept this syntax.

## Run different callback types together

The [mixed manager](../pkg/manager/manager_mixed.blood) lets a key reader,
an object operator and annotation policies use the same leadership,
diagnostics and shutdown path. Each has its own queue and workers.
This example runs the Greeting writer and a read-only callback for each
ConfigMap key. Both consume one metadata-only ConfigMap stream.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=writer,lab.example/v1,Greeting,dev,greeting \
  --controller=reader,v1,ConfigMap,dev,requests \
  --map=writer,v1,ConfigMap,metadata.name,metadata.name \
  --metadata-only=writer,v1,ConfigMap --metadata-only=reader,v1,ConfigMap
```

Both policies require `--cache`. The `requests` policy makes a live read
even for a delete notification. A watched keyed policy also requires
`--share-informers`. The `greeting` policy is specific to namespaced
`lab.example/v1` Greetings. In `manager` mode declare its secondary
mapping explicitly. Both policies watch all labels by default. Multiple
read-only callbacks can watch the same kind and scope.

In a Blood program use `Manager.operators()`, `register_operator` for object
callbacks and `register_keyed` with `Registration.requests` for keys.
Provide both `Operator` and `Requests` around `Manager.serve_mixed` or
`Manager.run_mixed`. With custom probes use `serve_mixed_with_checks`.
The key callback receives `req.metadata_only` so it can choose the same
representation for any live read.
