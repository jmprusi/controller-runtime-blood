# Reuse the operator API

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Coordinate several finalizers](#coordinate-several-finalizers)
- [Reconcile a key, including after deletion](#reconcile-a-key-including-after-deletion)
- [Reconcile application-defined keys](#reconcile-application-defined-keys)
- [Replace a typed controller's queue](#replace-a-typed-controllers-queue)

A Blood `controller_runtime.Operator` layer implements `reconcile`. It receives
the registration name, an immutable `Object` with original JSON, a mutable
worker-local `ApiClient`, and an optional `CacheReader`. The same layer can
dispatch several resource kinds by registration name. This is the core
of a registration with a shared cache and signal-aware shutdown.

```blood
let manager = controller_runtime.Manager.operators()
let resource = controller_runtime.Resource { version: "lab.example/v1", kind: "Greeting", ns: "dev" }
let config = controller_runtime.Registration.new("8001", resource, "")
config.watching = true
config.cached = true
config.workers = 4
manager.share_informers = true
manager.register_operator("greetings", move config)?
let paths = controller_runtime.FieldPaths { event: "metadata.name", root: "metadata.name" }
manager.map_fields("greetings", "v1", "ConfigMap", paths)?
provide { GreetingOperator(true, false) } {
    controller_runtime.Manager.serve_operators(move manager, "0")?
}
```

See the complete [entry point](../examples/greeting/src/main.blood) for the
providers and the [operator](../examples/greeting/src/operator.blood) for
the callback. A successful `ReconcileResult {}` completes the key.
`requeue_after_ms` schedules a live read without occupying the worker.
For [rate-limited polling](controllers.md#poll-with-the-per-key-rate-limiter) in watch
mode, set `requeue: true`. The next live read checks the observed UID.
A conflict starts a fresh attempt.

| Task | Blood API |
| --- | --- |
| Maintain a named object | `api.create_or_patch(resource, name, desired_json)?` or `api.create_or_update(resource, name, desired_json)?` |
| Read an object directly | `api.get_object(resource, name)?` returns `None` for an object 404. Discovery errors propagate. |
| Issue arbitrary object operations | `api.execute(op, body)?` or `obj.operation("patch")` for a named request |
| Create or repair a dependent | `api.ensure_controlled(root, resource, name, desired_json)?` |
| Check ownership | `root.controller_reference()?` and `api.controlled_by(child, root)` |
| [Adopt or detach an existing resource](client.md#change-owner-references) | `api.set_owner_reference(root, child, options)?` and `api.remove_owner_reference(root, child, controller_only)?` |
| Delete at the observed UID and revision | `api.delete_observed(child)?` |
| [Merge a keyed list](typed-client.md#merge-a-keyed-list) | `api.strategic_merge_from(observed, desired_json, schema, true)?` |
| [Edit a typed projection](typed-client.md#edit-a-typed-projection) | `api.merge_typed(binding, item.observed, item.value)?` |
| Edit its status | `api.merge_status_typed(binding, item.observed, item.value)?` |
| Compute a minimal merge patch from a complete edited copy | `api.merge_from(root, edited_json)?` |
| Apply a field set with an explicit field manager | `api.apply_object(resource, name, owned_json, options)?` and `api.apply_status(root, status_json, options)?` |
| Protect cleanup | `root.has_finalizer(key)` and `api.set_finalizer(root, key, present)?` |
| [Coordinate several cleanup steps](#coordinate-several-finalizers) | `controller_runtime.Finalizers.new<State>()`, `register`, `finalize` and `finalize_with` |
| Merge changes at an observed revision | `api.patch_observed(root, changes_json)?` |
| Write status | `api.require_status(root)?` and `api.patch_status(root, status_json)?` |
| Manage conditions | `controller_runtime.conditions_for(root)?`, `find`, `set`, `remove`, `status` and `status_with` |
| Emit a Kubernetes Event | `api.record_event(obj, category, reason, action, note)` with manager recording enabled |

The [controlled child helper](../pkg/controller/controllerutil/controlled_child.blood) accepts
the fields your controller manages. For a ConfigMap this can be just
`{"data":{"message":"Hello"}}`. It checks the live child and returns a
`ChildOutcome`. The [Greeting reconciler](../examples/greeting/src/operator.blood)
uses this to decide whether to report readiness, wait or report a name
conflict.

| Outcome | What happened |
| --- | --- |
| `Created` | The name was free. The helper supplied the identity and controller reference on create. |
| `Updated` | The owner matched and a merge patch used the child's resourceVersion. |
| `Unchanged` | All requested fields already matched. No write was needed. |
| `Conflict` | The existing object lacks this exact controller reference. It stays untouched. |
| `Terminating` | A controlled object is being deleted. Recheck later. |
| `Gone` | The child disappeared during the patch. Reconcile from a fresh read. |

The helper compares maps by the keys you supply and treats arrays as
whole values. Use it for arrays only when your controller owns every
element and accounts for API defaults. Omit `apiVersion`, `kind` and
`status`. Top-level `metadata` accepts only string labels and annotations.
Null merge-patch deletions are rejected. Use `patch_observed` for explicit
field removal. A namespaced owner and its child must share a namespace.
A server-side 409 remains an API error for retry. A missing discovery
entry or a contradictory `NotFound` response cannot authorize a create.

The [helpers](../pkg/client/operator_client.blood) use optimistic revisions.
After a successful finalizer change, read the root again before another
write. Deleting a child uses both UID and resourceVersion preconditions.
Pass [`patch_observed`](../pkg/client/patch/observed_patch.blood) a JSON merge patch
with only the fields you own. It validates the observed identity and adds
the object's `metadata.resourceVersion`. Duplicate keys, identity changes
and caller-supplied versions are rejected. A conflict goes back to your
reconciler for a fresh read and a new patch. The [rollout
example](../examples/rollout/src/operator.blood) changes one Pod template
annotation this way.

For a full edited copy, [`merge_from`](../pkg/client/patch/merge_from.blood) diffs
the desired JSON against `observed.raw`. It returns false for a no-op and
writes only changes with the observed revision. Omitting a previously
present map key deletes it. Arrays are replaced as a unit. The helper
rejects new null map values, changes to status and metadata edits outside
labels and annotations. Use a complete original here. A partial typed
view would imply deletions. Pass partial views to `merge_typed` instead.

The [condition helpers](../pkg/controller/controllerutil/conditions.blood) keep an existing
`lastTransitionTime` when only reason, message or observedGeneration
changes. They retain other conditions and unknown fields. The example
uses `--conditions` to manage `Ready` alongside its compact status fields.

## Coordinate several finalizers

Use a [finalizer registry](../pkg/controller/controllerutil/finalizers.blood) when several
independent cleanup steps protect one object. Register each key once.
Here `cleanup_storage` and `cleanup_dns` are application callbacks with
the signature `fn(mut controller_runtime.Metadata, mut State) -> controller_runtime.FinalizerResult`.

```blood
let registry = controller_runtime.Finalizers.new<State>()
registry.register("lab.example/storage", cleanup_storage)?
registry.register("lab.example/dns", cleanup_dns)?
let report = registry.finalize(mut metadata, mut fields)
```

On live objects the registry adds missing keys. During deletion it runs
only the callbacks whose keys are present. Successful callbacks lose
their key. A failed callback keeps its key and other callbacks can still
finish. Keep each step idempotent and independent of callback order.

The reconciler persists the changes requested by `report.updated` and
`report.status_updated`, including changes made during a failed attempt.
Handle every entry in `report.errors` by its `key` and `error`, then
retry as needed. Use `finalize_with` for cleanup that needs a worker's
`ApiClient`. The [native tests](../pkg/controller/controllerutil/finalizers_test.blood) demonstrate
an effectful cleanup, a partial failure and a successful retry.

## Reconcile a key, including after deletion

Use the [Requests API](../pkg/reconcile/requests.blood) for the controller-runtime
pattern where a callback receives a name and a namespace, even if the
object is gone. It receives `req.controller`, `req.resource` (including the
actual namespace) and `req.name`. The runtime also supplies
`req.observed_uid` (Go `ObservedUID`), the UID visible when the callback
starts. It is empty when there is no observed object. The callback
decides whether to perform a
live read, use the optional cache reader or work entirely from the key.
A replacement under the same name can be returned by a live GET. Check
its UID before relying on observations made during a previous attempt.

The [read-only example](../examples/requests/src/main.blood) explicitly reads
every queued key. A missing object completes the attempt. The example
classifies HTTP 400 as terminal and treats other errors as retryable.

```sh
make requests
.build/requests 8001 v1 Pod dev --watch '--selector=app in (web,worker)'
.build/controller-lab requests 8001 v1 Node - --watch --workers=2
```

A keyed controller can subscribe to a dependency after confirming that a
live root still has `req.observed_uid`. The [dependency example](../examples/requests/src/main.blood)
uses one live root GET and reads the ConfigMap through the cache.
The first completed snapshot and subsequent changes requeue the key.
A stale or retired UID cannot register a dependency for its replacement.

```sh
.build/requests 8001 v1 Pod dev --watch --watch-dependency=v1,ConfigMap,settings
```

Construct a `controller_runtime.Registration.requests(endpoint, resource, selector)`.
For continuous reconciliation set `config.watching = true` and
`manager.share_informers = true` on `controller_runtime.Manager.requests()`.
Call `manager.register_request(name, move config)?`. Provide a layer
implementing `controller_runtime.Requests` around
`controller_runtime.Manager.serve_requests(move manager, address)?` or
`run_requests`. The Go counterpart is `Controller.Request`.

The queue coalesces keys and includes watch deletions and objects
missing after a full relist. Retries use per-key backoff, with no default
attempt limit for this API. Set `config.retry.attempts` or `--max-attempts`
to cap consecutive errors. `Error.terminal` retires just that key until a new
notification. Return `ReconcileResult { requeue_after_ms: 500 }` for a
delayed check or `ReconcileResult { requeue: true }` to wait for the next
rate-limited attempt in watch mode. Perform writes with the client. A keyed callback cannot
return annotation changes because it has no implicit object revision.

### Predicates and other request sources

The [requests example](../examples/requests/README.md) can skip updates that
only affect status and enqueue specific keys after the initial sync.

```sh
.build/requests 8001 apps/v1 Deployment '*' --watch --metadata-only \
  --event-filter=generation --event-filter=labels \
  --enqueue-key=dev/frontend --enqueue-after-ms=200
```

`Registration.event_filters` accepts [EventFilters](../pkg/predicate/event_predicates.blood).
An update passes when a selected field changes. The built-ins cover
`generation`, `labels`, `annotations` and `resource-version`. They also
forward initial objects, additions, replacements, the beginning of deletion,
deletions and keys lost on relist. A custom `Predicate.filter` can inspect
the event kind and both object versions. It runs after the built-ins.
Skipping work leaves the cache current.

Implement `Managed.source` to consume a channel or another application
event stream. The [RequestEmitter](../pkg/source/requests_source.blood) is
scoped to one registration. Call `emitter.emit(namespace, name, priority)?`
with a concrete key, including for a deleted object or a key outside the
watch selector. Use `emitter.wait_ms(delay)?` for a cancellable delay.
The producer runs once after shared cache sync. It can return while the
controller continues. A producer error stops the manager.

### Wait for an external source to sync

Set `config.sync_source = true` on a watched request registration with
shared informers. Its `Managed.source` callback can enqueue the initial
keys, call `emitter.mark_synced()?` and continue streaming or return.
Repeated marks are harmless. Returning successfully before the first
mark is a startup error. A producer error still stops the manager.

While the source is loading, the dispatcher drains its bounded channel
and coalesces keys. Workers wait for the source, complete informer
snapshots and any required leadership. The controller's cache-sync
timeout includes the source startup. A second controller using the
same watch can start independently. See the [two-controller example](../test/bloodclient/src/sync_source.blood)
and its [live test](../test/integration/envtest_syncing_source_test.go).

### Attach a source after startup

Use [WatchSources](../pkg/source/watch_sources.blood) to attach typed sources
to an active request controller. Create one registry per watched controller
with shared informers. A slot holds one source until its handler exits.

```blood
let registry = controller_runtime.WatchSources.new<str>(2)?
defer controller_runtime.WatchSources.release(move registry)
let manager = controller_runtime.Manager.new<controller_runtime.SourceController<str, EventStreams>>()
manager.share_informers = true
let plan = controller_runtime.ControllerBuilder.new(move config)
plan.complete_sources(mut manager, registry, EventStreams { a, b })?
```

Use a watched, keyed request registration. The builder configures its
registry before committing the registration. Use `complete_typed_sources`
with a typed worker stage. A peer with no source uses `SourceController.plain()`.

For a custom policy, call `registry.configure(mut config)?` after setting
watch options and before registration.
Borrow the registry from the reconciler. Delegate its `Managed.source` to
`registry.serve(out, handler)?`. The registry opens the startup barrier
when it can accept requests. From a running reconciler, call
`registry.watch("orders")?`. It waits for the handler's `start` result.
A rejection returns to that caller and leaves other sources running.

For a late informer use `registry.watch_informer(id)?`. Its handler's
`run` must call `out.listen_informer` promptly and propagate attachment
errors. The caller waits for `add_handler`, including its error, without
waiting for an initial list or event. Once attached, the controller owns
the subscription and receives stream failures. Cancellation removes
a successful subscription once. A handler that needs the reconciler
to do more work before attaching would deadlock that caller.

Use `complete_source_binding` to pass a `SourceBinding` with a borrowed
registry and handler state. Use `CombinedController` with
`complete_informer_sources` to attach an initial provider and a late
registry to the same registration. Startup waits for both registrations
and any requested initial sync. The [example](../test/bloodclient/src/late_informer.blood)
uses a single late slot, recovers it after an attachment failure and
continues receiving events from both sources. See the [live comparison](../test/integration/envtest_late_informer_test.go).

Implement `SourceHandler<str>` or use your own portable description type.
`start` runs serially and should return promptly. `run` may wait for
events, emit keys into this controller and return at EOF. The runtime
does not wait for a late source to sync. A `run` error stops the controller.
Use cancellable waits so the manager can join every source on shutdown.
Capacity is 1–32 active or starting sources. A full registry rejects the
next request. Release the registry after the manager and callers return.

The [complete example](../test/bloodclient/src/late_source.blood)
attaches two streams from inside reconciliation. The [live test](../test/integration/envtest_late_source_test.go)
compares routing and a rejected start with upstream `Controller.Watch`.

### Subscribe to an external informer

Use [`Informer<T>`](../pkg/source/informer_source.blood) to adapt an
application-owned event source. With a watched, keyed request registration
and shared informers, implement `InformerHandler<T>` to filter events in
`accept` and enqueue work in `handle`. The [builder](../pkg/builder/builder_sources.blood)
accepts a borrowed provider and an application-owned handler.

```blood
let manager = controller_runtime.Manager.new<controller_runtime.InformerController<Event, Feed, Handler>>()
manager.share_informers = true
let plan = controller_runtime.ControllerBuilder.new(move config)
plan.complete_informer(mut manager, controller_runtime.InformerBinding { source: feed, handler: Handler {} })?
```

Use `complete_typed_informer` to pass a typed worker stage. A peer can
share the cache with `InformerController.plain()`. Registration defers
attachment until manager startup. The [working example](../test/bloodclient/src/informer_source.blood)
routes events to one of two controllers sharing the same watch.

For a custom policy, in `Managed.source` call
`out.listen_informer<T, Feed>(feed, predicate, handler)?`. The provider
implements `add_handler`, `next_event` and `remove_handler`. The runtime
runs the predicate before the handler, waits when the queue is full and
removes the subscription once on return, error or cancellation. The
provider must make a blocked `next_event` respond to cancellation.

A create includes the initial-list flag. An update carries both versions.
A delete includes the last item and a tombstone flag for a disappearance
detected during relist. The handler may emit zero or more concrete keys.
The [working example](../test/bloodclient/src/informer_source.blood)
uses a bounded `InformerChannel<T>` for a push-based feed.
A dedicated [`CacheListener`](../pkg/source/informer_source_cache.blood)
can also supply the events.

Ordinary sources attach without waiting for sync. To delay dispatch until
an initial prefix has been handled, set `Registration.sync_source` and
implement `handler_synced`. Its default is true on attachment.
For a late source, validate the descriptor in `SourceHandler.start` and
attach in `run`. An attach error there reaches the controller after
`watch` has returned.

The [live test](../test/integration/envtest_informer_source_test.go) sends a
create, an update, ordinary and inferred deletes and filtered events to
one of two controllers sharing a Kubernetes watch. The
[upstream tests](../test/integration/informer_source_test.go) also cover refused
registration and the caller's responsibility for detaching Go handlers.

### Share an application channel across controllers

Use [ChannelFanout](../pkg/source/channel_source.blood) to deliver each event
to multiple controllers. Build one hub per stream and assign a distinct
zero-based slot to each `Managed.source` callback. Each subscriber has its
own predicate, handler and bounded FIFO. The handler can emit several keys
or none. Normal queue deduplication still applies.

```blood
// In the application's serving scope
let hub = ChannelFanout.new<Wake>(2, 16)?
defer ChannelFanout.release(move hub)
// Register both controllers with a borrowed view of hub and slots 0 and 1.
scope {
    let distributor = fork { try hub.run(input) }
    defer std.tasks.Task.cancel(move distributor)
    Manager.serve_requests(move manager, "0")?
}
```

```blood
// In Managed.source
r.hub.listen(r.slot, emitter, |event| event.enabled) { event, out =>
    try project_wake(event, out)
}?
```

The hub borrows `input`. Closing the input drains buffered events and
leaves ordinary watches running. Cancelling a subscriber releases its
slot's backlog. Slow or unattached slots can block the distributor, so
attach every slot. A hub runs once and supports 1–64 slots with a positive
capacity per slot and at most 65,536 buffered events in total.
The [complete example](../test/bloodclient/src/channel.blood)
uses an application event type and two independent workqueues.
Run `make test-sources` for the upstream and native source tests.

### Subscribe to an existing informer

A producer can borrow its registration's synced feeds with
`emitter.cache_reader()`. This gives it the same namespace limits and
transformed objects as the controller. A reconciler can bind a dependency
to its current object. A source can start a watch on its own by
[acquiring an informer](#start-an-informer-without-a-primary-object).

The [ServiceAccount example](../test/bloodclient/src/listener.blood)
uses an independent [listener](../pkg/cache/cache_listener.blood) to send
keys into the normal workqueue. Inside `Managed.source`, with a registered
secondary resource called `account`, a minimal consumer looks like this.

```blood
let cache = emitter.cache_reader() ?? fail controller_runtime.Error { message: "no cache" }
let sub = cache.listen(account, 256)?
defer controller_runtime.CacheListener.close(move sub)
loop {
    let notice = sub.next()? ?? break
    if notice.event_type == "DELETED" && notice.previous is .Some(old) {
        emitter.emit(old.metadata.ns, old.metadata.name, 0)?
    }
}
```

For a dynamic dependency, replace `cache.listen(account, 256)?` with
`cache.listen_dynamic(account, 256)?`. Wait for the dependency or an
explicit informer handle to synchronize first. This registers a listener on the whole
filtered feed for one namespace or a granted cluster scope. It starts
no extra watch and does not keep the dependency alive.

When the controller drops the last dependency or handle, `next()`
drains outstanding notices and returns `None`, even if another controller
still uses the watch. Attach a fresh listener if the dependency returns.
The [dynamic example](../test/bloodclient/src/dynamic_listener.blood)
does this when a ConfigMap switches the ServiceAccount watch on and off.
The [live test](../test/integration/envtest_dynamic_listener_test.go) checks that
changes made while detached appear only in the new initial snapshot.

Registration takes a snapshot and joins the same watch in one operation.
The initial `ADDED` notices arrive in key order with `initial: true`.
`sub.has_synced()` becomes true when the last initial notice reaches the
consumer, immediately for an empty snapshot. `MODIFIED` carries detached
`previous` and `current` values. A `DELETED` notice carries the final
image in `previous`. If a replacement list shows that an object disappeared,
`tombstone` is true and the image comes from the cache.

Use `try_next()?` to poll or `sub.reader()` to borrow a receive handle in
a scoped task. `stop()` detaches only this listener, wakes blocked reads
and leaves queued notices available. `close` releases unread notices too.
Each listener covers one physical feed. Choose a concrete namespace for
each member of a selected set. A wildcard feed can also be narrowed to one
namespace. The limit is 64 active listeners per shared feed group and
1–16,384 queued notices per listener, including its initial snapshot.
If the snapshot cannot fit, registration fails. A live overflow disconnects
that listener and reports `ListenerOverflow` after the queued notices drain.
Register again to get a fresh snapshot. Other consumers and the watch
continue without waiting for the slow reader.

To replay the current rows on a timer for just one subscriber, borrow
`let ticker = sub.resync_task()` and run `ticker.run(30_000)?` in a
scoped task while consuming notices. Each tick delivers `MODIFIED` with
equal old and new values and `initial: false`. It uses no API calls.
The minimum positive period is one second. Zero disables replay.
Call `sub.stop()` before joining the task, or cancel the timer to keep
receiving ordinary changes. A listener supports one running timer. See
the [scoped examples](../pkg/cache/cache_listener_resync_test.blood).

### Start an informer without a primary object

Use an [informer handle](../pkg/cache/cache_informer.blood) in a shared-cache
controller to watch a new resource on demand. A source can do this even if
its primary collection is empty.

```blood
let cache = emitter.cache_reader() ?? fail controller_runtime.Error { message: "no cache" }
let feed = cache.acquire_informer(account)?
defer controller_runtime.CacheInformer.close(move feed)
if !feed.wait_for_sync(10_000) {
    fail controller_runtime.Error { message: "account cache did not sync" }
}
let accounts = cache.list(account, controller_runtime.CacheQuery {})?
let sub = cache.listen_dynamic(account, 256)?
defer controller_runtime.CacheListener.close(move sub)
```

Acquisition starts discovery asynchronously. `feed.has_synced()` polls
for the first complete snapshot. `wait_for_sync(ms)` returns false on
timeout or task cancellation. After sync, the normal reader supports
indexed lists, named lookups and subscriptions. A handle alone enqueues
no requests. The [example source](../test/bloodclient/src/lazy_informer.blood)
uses a listener to select which events enter the queue.

Each call holds a separate interest in the feed. Closing the final handle
and dropping all root subscriptions releases the slot and cancels outstanding
network calls. Another acquisition starts from a fresh list. The [live
comparison](../test/integration/envtest_lazy_informer_test.go) checks the API traffic
and a replacement object with the same name. The normal dynamic source
limits apply, including 32 physical feeds, one concrete allowed namespace
or an explicit cluster grant, and no duplicates of static registrations.

### Map a secondary event to a request

Kubernetes may tell you about a dependent after its parent disappeared.
Use a [direct mapping](../pkg/handler/request_mapping.blood) to enqueue root
names even when they are absent or filtered out of the root cache.
For example, let a ServiceAccount annotation name a ConfigMap to check.

```sh
.build/requests 8001 v1 ConfigMap dev --watch --selector=watched=yes \
  '--map-request=v1,ServiceAccount,metadata.annotations["lab.example/request"]'
```

The path can return a string or multiple names. Updates schedule the
union of old and new names, once per key for that event. A deletion or
loss on relist schedules the previous names. Invalid names and keys in
other namespaces are ignored. The secondary uses the root registration's
scope and needs its own LIST and WATCH permissions. A root selector
does not filter this secondary. The [live comparison](../test/integration/envtest_request_map_test.go)
checks real successful and missing GETs against upstream
`handler.EnqueueRequestsFromMapFunc`.

Call `manager.map_request_field(name, secondary, path)?` in Blood. For
custom logic implement `Managed.request_mapping` to return a function
of type `fn(Object) -> Vec<RequestKey>` and call
`manager.map_requests(name, secondary)?`. Go accepts `MapRequestField`
or `MapRequests(name, secondary, mapper)`. For a join that only targets
matching cached roots, use [field mappings](cache.md#map-changes-by-field-value).

### Handle each phase of a secondary watch

Use a [request handler](../pkg/handler/request_handler.blood) to choose which
keys each kind of event should enqueue. This example sends a different
request for a ServiceAccount found at startup, one added later and one
whose deletion was inferred after a watch expired.

```sh
.build/requests 8001 v1 ConfigMap dev --watch --selector=watched=yes \
  --handle-request=v1,ServiceAccount,initial,metadata.annotations.seed \
  --handle-request=v1,ServiceAccount,create,metadata.annotations.add \
  --handle-request=v1,ServiceAccount,unknown-delete,metadata.annotations.lost
```

Choose one field path per phase. Other phases emit nothing. `update-old`
and `update-new` read the previous and current versions and deduplicate
their keys. `delete` reads the actual deletion event. `unknown-delete`
uses the previous cached object after a complete relist. A rejected
update still becomes the previous version for the next accepted update.
Use this handler or `--map-request` for a given secondary kind.

For custom logic return `fn(ObjectEvent) -> Vec<RequestKey>` from
`Managed.request_handler` and call `manager.handle_requests(name, secondary)?`.
The handler runs once per accepted event. Only valid keys in the event
namespace are admitted. For field paths, build `RequestEventFields.new()`,
call `fields.add(phase, path)?` and register it with
`manager.handle_request_fields(name, secondary, fields)?`.
Go accepts `Manager.HandleRequests(name, secondary, handler)`.

The [upstream comparison](../test/integration/envtest_request_handlers_test.go)
uses `handler.Funcs`. A gateway replaces a single deletion with an
expired-cursor error. The test checks the resulting GETs after the real
API server supplies a fresh list and the watch resumes.

## Reconcile application-defined keys

Use a [typed controller](../pkg/controller/typed_controller.blood) when the unit of
work is an application value. For example, two assignments can refer to
different shards of the same ConfigMap. The
[stream example](../examples/stream/README.md) consumes a bounded channel of
`TypedRequest<Assignment>` and needs only `get` and `patch` on the target.
It performs no implicit Kubernetes reads. The
[live comparison](../test/integration/envtest_stream_test.go) uses upstream
`NewTypedUnmanaged` and `source.TypedChannel`, forces both workers to read
the same revision, then replays the assignments to verify idempotence.

```blood
let controller = controller_runtime.TypedController { workers: 2, max_pending: 32 }
let report = controller.run(input) { key =>
    reconcile(key)
}?
```

Here `input` is an application-owned `std.sync.Channel<controller_runtime.TypedRequest<K>>`.
Derive `Eq` and `Hash` for a cloneable, portable key with stable equality.
Each request carries the key and an optional signed `priority`, default zero.
The callback returns `Result<controller_runtime.ReconcileResult, controller_runtime.Error>`.
It can use captured shareable services and perform explicit writes.
Returning annotation changes is an error. The Go counterpart is
[`RunTyped`](../test/reference/typed_controller.go) with `TypedEvent[K]`
and `reconcile.TypedReconciler[K]`.

The controller starts one worker by default and accepts up to 32. It runs
each key serially. A notification during a run asks for one follow-up.
When `max_pending` distinct keys are active, ready or waiting for timers,
it stops receiving from the channel until capacity returns. The default
limit is 1,024. Closing the channel drains pending work including delayed
checks and retries. The default budget is three consecutive failed attempts.
Use `retry: controller_runtime.workqueue.RetryPolicy { attempts: 0 }` for unlimited retries.
A callback that polls forever needs explicit cancellation to stop.
Cancellation joins the workers and leaves the caller's channel open.

`TypedReport` counts completed attempts, successes, errors, retries actually
scheduled, terminal failures and exhausted keys. A successful poll or
delayed check counts as a success. Report recoverable errors through the
callback. Native assertion traps still terminate the process.

A standalone `ApiClient` can open a [pool](../pkg/client/transport/client_pool.blood)
with `let pool = api.pool(2)?`. Defer `controller_runtime.ApiClientPool.close(move pool)`.
Pass `pool.borrow()` to scoped workers and call `with_client` to borrow one
session exclusively for the callback. Each session keeps its own discovery
cache and reuses a connection. Acquiring one of the 1–32 slots waits for
capacity or cancellation. A scripted client or manager observer stays
within its original scope and cannot start a separate pool.

### Connect typed keys to a manager

The [managed stream example](../examples/stream/src/managed.blood) projects
each ShardAssignment from the shared cache into a (namespace, target,
shard) key. Both the Blood host and the standalone example accept
`assignments ENDPOINT NAMESPACE --watch`. See the [example and CRD](../examples/stream/README.md#watch-shardassignments)
and [live upstream comparison](../test/integration/envtest_managed_typed_test.go).

Use `manager.register_typed<K>(name, move source, controller)?` on a
request manager with shared watched caches. For a custom policy, call
`register_typed_with`. A registration adds a request controller and a
leader-only runnable atomically. In Go, call `RegisterTyped` with a
projector and a typed reconciler. In Blood, bind the returned route
and a fresh `route.input()` channel into two layers.

1. In `Requests.reconcile`, call `route.project(input, req, reader, project)?`.
   The projector receives an owned snapshot or `None` and an updated UID
   hint. It returns one typed request, no work or an error. The latest
   cache state wins. An old body is unavailable after deletion.
2. In `Runnables.run`, call `route.run_managed(api, input, name)` with the
   worker callback to publish metrics. `route.run(input, name)` runs the
   same queue without managed instrumentation. To use Kubernetes, create `route.pool(api)?` from this
   registration's credentials. Close the pool when the workers join.
3. Start the manager with `serve_requests_with_runnables` or its
   cancellable counterpart `run_requests_with_runnables`. Release the
   channel after the manager returns. Use a separate channel per route
   and per manager run.

For a declarative registration, call
`plan.complete_typed<K>(mut manager, controller)?` or
`plan.complete_typed_with<Policy, K>(mut manager, move policy, controller)?`.
The plan applies its ownership, watch, index, filter, election and
startup settings to the registration. Both stages roll back on error.

- `route.project_many(input, req, reader, project)?` maps one current
  snapshot to zero or more typed keys. Returning an error sends none.
  Keep reconciliation idempotent because shutdown can interrupt the sends.
- `hub.listen_typed(slot, input, accept, project)?` delivers raw events
  to the same queue with their own filter. Closing the raw input leaves
  the typed channel open for the registered watches.
- Run the channel distributor and subscriber in independent scoped tasks.
  The typed worker waits for the registration's initial sync and any
  required leadership. A producer blocked on the handoff cannot itself
  be responsible for marking the source synced.

The [typed builder example](../test/bloodclient/src/typed_builder.blood)
uses an application key with a name and a shard number. A single event
can enqueue several shards of the same name. The [live test](../test/integration/envtest_typed_builder_test.go)
compares those requests with an upstream typed builder.

The typed queue has its own retry budget and capacity. One additional
handoff can be buffered in Blood. At capacity, projection workers wait.
Shutdown cancels waiting senders and joins active workers before an
optional Lease release. Projection preserves the source's dispatch
priority, including −100 for initial events. A nonzero `TypedRequest.priority`
overrides it. Set `override_priority: true` to specify zero explicitly.

A typed callback can also change the next attempt's priority. In the
default typed queue, set `ReconcileResult.priority` for a delayed check
or a rate-limited poll. For a retryable failure, set `Error.retry_priority`.
The value `.Some(0)` explicitly resets priority. Without an override, the
dispatcher keeps the current priority. An intervening event can raise
the pending priority. Changing priority preserves the retry count and
the minimum delay for a server-directed retry.

Set `TypedController.reconcile_timeout_ms` for a separate, cooperative
deadline on each typed attempt. The assignments example applies
`--reconcile-timeout-ms` independently to projection and target processing.
A retry gets a fresh deadline and leaves the projection's counters alone.
Scrape `controller_runtime_*` and `workqueue_*` using the controller name
for projection and `NAME/typed` for the target queue. The [live test](../test/integration/envtest_typed_timeout_test.go)
blocks an HTTP/2 PATCH, lets a second target finish and compares timeout,
retry, priority and histogram samples with upstream `controller.NewTyped`.

## Replace a typed controller's queue

A [queue factory](../pkg/controller/typed_queue_driver_run.blood) receives the
registered controller name and validated retry policy. Call
`route.run_managed_with_queue(api, input, name, factory, callback)?` from
a manager runnable, or `controller.run_with_queue(name, input, factory, callback)?`
for standalone work. The default methods keep their existing scheduling.

The [newest-first example](../test/bloodclient/src/queue_driver.blood)
uses a `QueueDriver<Delivery, DeliveryStack>` and assigns increasing
priorities on arrival. It delegates timers, deduplication and retries to
`TypedQueue.with_policy`. It attaches `route.queue_meter(api)` when
available. Worker metrics and timeouts remain active independently.

One dispatcher owns the state. Keep its hooks synchronous and nonblocking.
For [independent storage](../pkg/controller/typed_queue_driver_test.blood), issue a
`TypedItem` per dispatch and track its receipt through completion. Account
for running and delayed keys when reporting capacity. Honor the retry budget
and any server delay, and reject outcomes the driver cannot schedule.
On completion, `TypedItem.requeue_priority` carries the optional priority
for the next offer. The built-in queue applies it only after validating
the key and receipt. A custom driver can forward the item to `TypedQueue`
or choose how to order the work.
Shutdown runs after workers join, including cancellation and driver errors.

The [live test](../test/integration/envtest_queue_driver_test.go) holds one worker,
sends shards 1, 2, 2, 3 and observes 3, 2, 1 at the API server. One HTTP 500
produces a single retry of shard 1. It also checks cancellation while the
worker is waiting.

### Concurrent typed queues

Use a [concurrent driver](../pkg/workqueue/concurrent_driver.blood) when each
worker should claim its own key. Register the source with
`plan.complete_typed_concurrent<K>(mut manager, controller)?` or
`manager.register_typed_concurrent<K>(name, move source, controller)?`.
Keep the same projection and channel. Create one queue per manager run
in the leader runnable.

```blood
let queue = controller_runtime.workqueue.ConcurrentQueue.new<str>()
defer controller_runtime.workqueue.ConcurrentQueue.close(move queue)
route.run_managed_concurrent_with_context(api, input, name, queue) { key, logger =>
    reconcile(key, logger)
}?
```

`run_managed_concurrent` takes a key-only callback. Use the context variant
above for manager values, a reconcile ID and application logs. A pooled
HTTP session has no manager scope. The [live example](../test/bloodclient/src/live_concurrent_driver.blood)
gets its namespace from the callback and borrows one client per request.
For standalone workers, call `controller.run_concurrent(input, queue, callback)?`.

The controller applies `workers` and `reconcile_timeout_ms`. The queue owns
capacity, deduplication, delayed work and rate limiting. Server retry hints
and the controller's retry budget only apply on the dispatcher-owned path.

For priority scheduling, change the queue in the example above. Both
variants accept the same input channel and callback.

```blood
let queue = controller_runtime.workqueue.ConcurrentPriorityQueue.new<str>()
defer controller_runtime.workqueue.ConcurrentPriorityQueue.close(move queue)
```

The priority queue receives `TypedRequest.priority`. A promotion joins the
end of its new priority class. A retry or a poll keeps the priority that
the worker took from the queue. Set `ReconcileResult.priority` for a poll
or `Error.retry_priority` for a failed attempt to change the next offer.
Use `.Some(0)` to reset to zero. A new event for the same key can still
promote the pending offer.

The FIFO driver ignores priorities. A custom [concurrent driver](../pkg/workqueue/README.md#concurrent-queue-drivers)
can opt in by implementing `queue_offer` and `queue_take`. The manager
reports reconcile metrics for either queue. To measure a built-in typed
queue and its projection separately, enable [concurrent queue metrics](observability.md#measure-concurrent-queues).
Custom drivers supply their own queue metrics.
See the [ShardAssignment example](../examples/stream/README.md#watch-shardassignments)
for a working registration.

Keep the input open during the run. Cancel the enclosing task to stop.
The driver must wake every blocked call on shutdown. Workers return each
claimed key exactly once before the runnable exits. Cancellation may leave
pending work unprocessed. The [shutdown test](../test/integration/envtest_concurrent_driver_test.go)
holds two API reads open and verifies that both disconnect without starting
a third request.
