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

## Work across two clusters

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
