# Reconcile a resource kind

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [What the sample does](#what-the-sample-does)
- [Registering controllers](#registering-controllers)
- [Shared cache and event filtering](#shared-cache-and-event-filtering)
- [Workers and retries](#workers-and-retries)
- [Periodic reconciliation](#periodic-reconciliation)
- [Stream the initial cache](#stream-the-initial-cache)
- [List paging and recovery](#list-paging-and-recovery)
- [Watch mode](#watch-mode)

Build with `make controller-lab reference`. The two binaries accept the same command.

```text
reconcile ENDPOINT API_VERSION KIND [--namespace=NS] [--watch] [--cache]
          [--workers=N] [--controller=message] [--controller=owner]
          [--verify-after-ms=N] [--isolate-errors] [--max-attempts=N]
          [--retry-base-ms=N] [--retry-max-ms=N]
          [--ca-file=PATH] [--token-file=PATH]
```

These examples can write annotations. Use a disposable loopback test API.
The first command runs one pass over ConfigMaps. The second keeps watching
a namespaced custom resource and reconciles two fields together.

```sh
.build/controller-lab reconcile 8001 v1 ConfigMap --namespace=sample
.build/controller-lab reconcile 8001 lab.example/v1 Person --namespace=dev --watch --cache --workers=4 \
  --controller=message --controller=owner
```

For a cluster-scoped kind omit `--namespace`. A namespaced kind requires
an explicit namespace or `'--namespace=*'` for every namespace. The runtime discovers
the resource once, follows list continuation tokens and then watches from
the list's resourceVersion when requested. It uses the client's
[transport and credential options](client.md#transport-and-credentials).

The sample only manages objects labeled `mirror.blood.dev/enabled=true`.
For a `v1` ConfigMap the source is `data`. For other kinds it is `spec`.
For example, the following resource needs the annotation
`mirror.blood.dev/message=hello` when using the default message policy.

```json
{
  "apiVersion": "lab.example/v1",
  "kind": "Person",
  "metadata": {
    "name": "kai", "namespace": "dev", "resourceVersion": "73",
    "labels": {"mirror.blood.dev/enabled": "true"}
  },
  "spec": {"message": "hello", "owner": "team-a"}
}
```

The sample reads only the selected fields. An empty string is a value.
An absent or null source removes the corresponding managed annotation.
A non-string value in a selected field fails reconciliation. Writes are
optimistic merge patches on metadata, so unrelated fields in a CRD never
need to round-trip through the patch. Discovery lets the runtime target a
new kind without a source change. Kinds with different field layouts need
a policy that reads the appropriate fields.

### Register your own Blood policy

The [Pod example](../examples/podnode/src/main.blood) is a separate Blood
package. It reads `spec.nodeName` and owns `mirror.blood.dev/node`.
Run `make test-podnode` to see it discover Pods, list a namespace, retire
one malformed Pod with a terminal error and patch the scheduled node
onto another labeled Pod in a local fixture. To build
the example alone, use `make podnode`. The binary accepts
`.build/podnode ENDPOINT NAMESPACE [--watch-configmaps]` and the
[common credential options](client.md#transport-and-credentials). For a disposable
namespace with Pods labeled `mirror.blood.dev/enabled=true`, try

```sh
.build/podnode kubeconfig dev --kubeconfig=./fixture.yaml --watch-configmaps \
  --http2 --event-filter=labels
```

Without a watch flag the operator runs a single snapshot. `--watch` watches
Pods alone. The extra event filter in this example suppresses annotation-only
updates to Pods. Mapped ConfigMap changes can still trigger a repair.

With `--watch-configmaps`, the example watches Pods and ConfigMaps.
Its custom mapper reads `spec.volumes[].configMap.name` on each Pod.
A ConfigMap change schedules only the Pods that mount it directly. The
fixture checks that a Pod mounting the same ConfigMap twice receives
one fresh read and a separate Pod stays untouched. The [real API test](../test/integration/envtest_podnode_test.go)
compares the mapper with an upstream controller using `IndexField`.
Both have `get`, `list`, `watch` and `patch` on Pods, and just `list` and
`watch` on ConfigMaps.

```blood
let pods = controller_runtime.Resource { version: "v1", kind: "Pod", ns: "dev" }
let config = controller_runtime.Registration.new("8001", pods, "mirror.blood.dev/enabled=true")
config.cached = true
config.workers = 4
```

Register the annotation with `Registry.register`, supply its eligibility
and desired-value callbacks to `Predicate`, then register the controller
with `manager.register`. Use `manager.map_events` for the optional ConfigMap
source and `Manager.serve` to run until completion or shutdown. A discovered
`Object` exposes its version, kind, metadata and original JSON in `raw`.
The [runtime](../pkg/runtime/runtime.blood) checks the resource identity before
dispatch. Each worker uses a separate connection to the same discovered
collection. The [example's integration test](../test/integration/podnode_test.go)
checks the exact request path, selector, annotation and resourceVersion.

The Blood `Reconciler.reconcile` method now returns
`controller_runtime.ReconcileResult`. To migrate a policy that returned a
vector of annotation changes, wrap that vector in
`controller_runtime.ReconcileResult { changes }`. A policy can also request a
fresh read without writing anything. For example, return this result when
an external operation is still pending.

```blood
return controller_runtime.ReconcileResult {
    changes: Vec.new<controller_runtime.Annotation>(),
    requeue_after_ms: 500,
}
```

Return zero delay once the operation finishes. Use
`fail controller_runtime.Error.terminal("invalid configuration")` to retire
the current key without retrying it. Future notifications can still
schedule that key. Set `config.retry` to a
`controller_runtime.workqueue.RetryPolicy { base_ms: 100, max_ms: 2000, attempts: 6 }`
to customize backoff for that registration.

In the [Go reference](../test/reference/controllers.go), the optional
`Controller.After` callback receives the original object and a boolean
indicating whether the attempt patched it. Return
`reconcile.Result{RequeueAfter: 500 * time.Millisecond}, nil` for a new
read or return `reconcile.TerminalError(err)` as the error to stop retries
for this key. When several policies request checks on the same object,
the earliest positive delay wins.

## What the sample does

For the original loopback ConfigMap sample both binaries accept
`PORT NAMESPACE [--watch] [--cache] [--workers=N] [--controller=NAME]...`.
They talk to a Kubernetes JSON API at `http://127.0.0.1:PORT` and reject
redirects. Only use a test endpoint where writes are intended.

Blood opens [TCP sockets](../pkg/client/transport/socket.blood) directly. Each worker
can reuse an HTTP/1.1 connection. [Response framing](../pkg/client/transport/wire.blood)
and [streaming gzip](../pkg/client/transport/gzip.blood) run in process.
Both controllers are tested with an empty executable search path.

1. List ConfigMaps in the namespace labeled `mirror.blood.dev/enabled=true`.
2. Read each key again by default, or use the latest informer snapshot with
   `--cache`. Skip deleted, terminating or newly opted-out objects.
3. Mirror each selected data key to its annotation. An empty string is a
   value. Removing a data key clears its annotation.
4. Only patch a difference. Include `resourceVersion` to detect competing edits.

## Registering controllers

The default `message` controller mirrors `data.message` to
`mirror.blood.dev/message`. The `owner` controller mirrors `data.owner` to
`mirror.blood.dev/owner`. Explicit flags select exactly the controllers
listed. Unknown and duplicate names fail before any request.

```sh
.build/controller-lab 8001 sample --cache --watch --workers=4 --controller=message --controller=owner
```

Both controllers share a single LIST, watch stream, queue and optional cache.
Each sees the same object. When either input changes, the worker computes
all selected edits and sends at most one optimistic merge patch per attempt.
An edit conflict triggers a live GET and a fresh computation of both changes.
The controller leaves all unselected annotations alone.

The [Go registry](../test/reference/controllers.go) and
[Blood registry](../pkg/controller/controllers.blood) reject overlapping annotation
ownership. To add a policy, give it a name and a distinct annotation, then
define how to compute its desired value in the sample. The runtime compares
that value with the observed annotation for filtering and reconciliation.

## Shared cache and event filtering

Use `--cache` for one pass or combine it with `--watch`. For example, against a
disposable loopback API on port 8001, run the Blood controller with four workers.

```sh
.build/controller-lab 8001 sample --cache --watch --workers=4
```

The initial list seeds one in-memory store for the selected namespace. All
workers share it through the dispatcher. When a worker becomes available,
the dispatcher takes a snapshot of the latest object for that key. The first
attempt can patch directly using its `resourceVersion`, saving a GET. A
retry reads the API again so a conflict cannot replay a stale patch.

For a cached one-shot run of the built-in annotation policies, only the
key and resource version need to survive the scan for a first observation
that is ineligible or already converged. The temporary map is discarded
on list expiry and after the last page. A duplicate with the same revision
replaces the full snapshot without generating an event. Queued objects,
watch stores, custom event filters, request handlers and shared cache
readers keep their ordinary full snapshots. For programmatic annotation
policies in Blood, set `Predicate.compact_seed` only if `eligible` and
`desired` are pure. The default is off.

The [cache tests](../test/conformance/cache_test.go) compare one pass over 100
ConfigMaps with 10 stale annotations and no conflicts.

| Mode | LIST | Per-object GETs | PATCHes |
| --- | ---: | ---: | ---: |
| Default | 1 | 100 | 10 |
| `--cache` | 1 | 0 | 10 |

The informer follows the watch stream independently of which events produce
work. This matters when an object changes while it waits in the queue.

| Observation | Result |
| --- | --- |
| Selected data changes and any managed annotation is out of date | Queue a reconciliation |
| Managed annotation edited or removed | Repair it if it differs from its source |
| Already converged, duplicate event or unrelated metadata change | Avoid an extra reconciliation |
| Deleted, terminating or opted out | Skip any pending write for that key |
| Clean watch disconnect | Retain the cache and resume from the watch position |
| Expired watch | Replace the store from a fresh list |

Only list and watch observations populate the cache. PATCH responses and
live retry reads cannot overwrite a newer watch event. Each controller
instance keeps its own in-memory store. Without `--cache`, each attempt
uses a live GET.

In Blood, [`ObjectStore`](../pkg/cache/cache.blood) validates keys and
versions and handles updates and eviction. The sample supplies
[`eligible` and `desired` callbacks](../cmd/controller-lab/src/main.blood). The registry
uses them to decide whether an observation needs work. The dispatcher
checks eligibility again before assigning a worker. Even a filtered update
can supply a newer version to a queued write.

## Workers and retries

The default is one worker. Set `--workers=4` to reconcile up to four distinct
objects at once. Both modes accept 1 to 32 workers. Each queue is scoped
to one resource kind and namespace or to a cluster-scoped kind.

| When a change arrives | What the queue does |
| --- | --- |
| The key is new | Enqueue it for the next available worker |
| The key is pending, backing off after an error or waiting for a rate-limited poll | Keep its place and its retry deadline |
| A successful key is waiting for verification | Cancel its timer and queue the new work immediately |
| A worker is already processing the key | Schedule one follow-up reconciliation, even for a burst of changes |

By default, object reads and patches get up to three attempts for HTTP 409, 429 and 5xx.
Each retry starts with a fresh GET. The delay is 100 ms before the second
attempt and 200 ms before the third. A numeric `Retry-After` header can
extend the delay. The limit applies per key, so another key can use the
worker during backoff. Completion and fixed-delay verification clear
that key's retry history.

### Set a cache startup deadline

Cached controllers in watch mode have two minutes to finish their initial
snapshots. Set `--cache-sync-timeout-ms=30000` for a manager default or
`--cache-sync-timeout-ms=writer,5000` to give just `writer` five seconds.
You can supply both. Each value accepts 1 through 86,400,000 ms.

The clock starts after discovery and any cold leadership wait. A warm
standby starts its clock as soon as its sources can start. Every required
source must finish, including namespace splits, secondary watches, all
LIST pages or the initial watch-list bookmark. A controller that finishes
in time is clear even while others are still warming up. Expiry stops the
manager and identifies the controller. Later relists, the first reconcile
and the wait for leadership on a warm standby have separate lifetimes.

In Blood set `manager.cache_sync_timeout_ms` and call
`manager.set_cache_sync_timeout("writer", 5000)?` before running. Go
uses `Manager.CacheSyncTimeout` and `Manager.SetCacheSyncTimeout` with
`time.Duration`. See the [live timeout test](../test/integration/envtest_cache_sync_test.go).

### Set a deadline for each attempt

Use `--reconcile-timeout-ms=2500` to give each attempt 2.5 seconds,
including reads and writes made by the callback. Configure
`Registration.reconcile_timeout_ms` in Blood or
`RunOptions.ReconciliationTimeout` in Go. The CLI accepts 1 through
3,600,000 ms. Omitting the option preserves the existing request and
transport timeouts.

The deadline starts when a worker takes the attempt. It excludes time
in the queue, backoff, the initial informer sync and other workers.
The [Blood worker](../pkg/reconcile/reconcile_timeout.blood) cancels and joins
the individual callback and replaces the interrupted connection. It keeps
discovery results. An interrupted read or write normally triggers a new
attempt under the usual retry budget. A write might already have reached
the API server. Re-read the current state before retrying.

Cancellation is cooperative. A CPU-bound callback with no cancellation
point can delay shutdown or expiry. A callback that handles cancellation
and returns a result keeps that result. The timeout counter still advances.
An API error, a shorter network timeout or manager shutdown alone does
not increment that counter.

The [HTTP/2 test](../test/integration/envtest_timeout_test.go) stalls a single
live GET. It checks that a second key completes during the stall, the
first stream closes, only one key retries and a subsequent event arrives
on the existing watch. The same test compares results and metrics with
`controller.Options.ReconciliationTimeout` on the upstream manager.

### Priority and throughput

By default a discovered watch puts the initial snapshot and local resyncs
at priority `-100`. Live changes use `0`, so they can be handled before a
large initial backlog drains. One-shot work defaults to `0`.

Use `--priority-annotation=KEY` to read a signed 32-bit decimal priority.
Missing or invalid values default to zero. Larger values run first, with
FIFO order for ties. The queue stays FIFO while all ready priorities are
equal and switches to a heap when they diverge. A higher priority can
raise pending work without bypassing an error backoff.
Programmatic policies can set
`Predicate.priority` in Blood or `Controller.Priority` in Go instead.

### Change priority on requeue

With the default dispatcher or a concurrent priority queue, a poll,
delayed check or retry normally keeps the priority of the current attempt.
Use `ReconcileResult.priority` to change the next scheduled check.

```blood
return controller_runtime.ReconcileResult { requeue: true, priority: .Some(-10) }
```

On failure set `Error.retry_priority` instead. Blood returns one outcome.
Go can return both a result and an error, and upstream takes the priority
from the result before processing the error. Both APIs distinguish zero
from an absent override. Use `.Some(0)` to return to normal priority.
A terminal error never schedules a retry.

Changing priority leaves the backoff and retry budget in place. If a
new event has already queued the key, the higher pending priority wins.
A concurrent snapshot retry must still match its original object. A
superseded attempt cannot promote work for a replacement.

The [requests example](../examples/requests/README.md#poll-until-a-label-matches)
applies a fixed override with `--requeue-priority=N`. The [shared tests](../test/conformance/requeue_priority_test.go)
cover both schedulers. FIFO drivers ignore priority.

### Limit throughput

`--reconcile-qps=N` limits worker starts per second for each controller.
`--reconcile-burst=N` permits a burst after idle time, defaulting to one.
Both values range from 1 to 100,000. The burst option requires QPS.
The gate also covers retries and scheduled checks. It does not impose
a limit on individual HTTP requests made inside one attempt.

Use `--retry-qps=10 --retry-burst=20` to give each controller a separate
budget for scheduling retries. Both numbers are required and range from
1 to 100,000. A retry or rate-limited poll reserves a token. The delay is the **maximum** of the reservation, the per-key backoff
and the server's `Retry-After`. Fresh work, fixed-delay checks and
exhausted keys consume no retry tokens. Several keys with a longer common server
delay may wake together. Use the dispatch gate as well to cap worker starts.

The corresponding fields are `Registration.retry.qps` and `.burst` in
Blood and `RunOptions.RetryQPS` and `RetryBurst` in Go. Both default to
zero. The [queue](../pkg/workqueue/queue_retry_bucket.blood) rounds fractional
nanoseconds up and preserves fractional tokens across reservations.

To replace the ready queue for a standard controller, set
`Predicate.ready_queue = .Some(hooks)` in `Managed.predicate()`.
The [working example](../test/bloodclient/src/object_queue.blood)
selects the most recently notified key. If `a, b, a, c` arrive before
dispatch, the worker gets `c, a, b`. The [live test](../test/integration/envtest_object_queue_test.go)
also runs an independent FIFO registration on the same watch and retries
one failed request.

Implement the synchronous [ReadyQueue hooks](../pkg/workqueue/queue_storage.blood)
on the dispatcher. `start` receives empty storage, the controller name,
the namespace scope and the retry policy. `push` adds one distinct ready
key. `touch` can reposition it when a duplicate arrives or its priority
rises. `pop` returns one of those keys unchanged, and `len` reports only
ready keys. Each dispatcher owns its storage. A discarded partial initial
snapshot starts with fresh storage. A wrong count, missing item or attempt
to return an unknown, delayed or running key stops the controller.

For custom timing, set `Predicate.delay_queue = .Some(hooks)` alone
or together with `ready_queue`. A standalone queue accepts the same
driver through `queue.use_delay_queue(controller, scope, hooks)`.
The [working example](../test/bloodclient/src/object_delays.blood)
adds a 250 ms hold to fixed requeues and retries and rounds each deadline
up to a 10 ms boundary. The [live test](../test/integration/envtest_object_delays_test.go)
checks both deadlines after an API error and a successful request.
A fresh ConfigMap event interrupts a separate hour-long requeue.

The [DelayQueue hooks](../pkg/workqueue/queue_delays.blood) use absolute monotonic
nanoseconds. `put` may postpone the requested deadline. A priority update
preserves the current deadline. `pop_due` removes one earliest key and
chooses among ties. `cancel` removes a superseded wait, `next_deadline`
returns the next wake-up time and `len` counts only waiting keys.
The runtime checks both the count and the earliest time against its own
indexed deadlines. Returning an early, unknown or duplicate key stops
the controller. A new event can interrupt a fixed delay, while retry
backoff remains protected.

The runtime retains dirty-key coalescing, rate limits and metrics.
A notification while the worker is running produces one follow-up when
it finishes. Typed controllers can also replace the scheduler through
`QueueDriver`.

For a custom stateful policy, set `Predicate.rate_limiter` in your
`Managed.predicate()` implementation. A [Blood limiter](../pkg/workqueue/queue_rate_limiter.blood)
supplies `when`, `forget` and `num_requeues`. The dispatcher gives each
registration its own `RetryState` with count and string maps. Keys are
`namespace/name` or the bare name for a cluster resource. In Go, assign
a fresh `workqueue.TypedRateLimiter[client.ObjectKey]` to each
`Controller.RateLimiter`.

Callbacks run on the queue owner and must return promptly. `when` returns
milliseconds in Blood. The queue caps the local delay, then takes the
maximum with the retry bucket and server hint. `num_requeues` is for
inspection. The queue counts consecutive errors separately. It forgets
state on completion, a fixed delay, terminal or exhausted failures and
cancellation of pending retries.
Use either a stateful limiter, a custom retry-delay callback or fast/slow
backoff. See the [per-key tests](../pkg/workqueue/queue_rate_limiter_test.blood).

### Poll with the per-key rate limiter

A watched controller can ask for another attempt after a successful
read. For instance, an external provisioner may set a label once a
resource is ready. This example ignores label-only updates and polls
until it sees the label or the object disappears.

```sh
.build/requests 8001 v1 ConfigMap dev --watch --event-filter=generation \
  --requeue-until-label=lab.example/ready=yes --retry-base-ms=500 --retry-max-ms=8000
```

Return `ReconcileResult { requeue: true }` in Blood or
`reconcile.Result{Requeue: true}, nil` in Go for this behavior. An error
takes precedence over either result. A positive `requeue_after_ms` takes
precedence over `requeue` and resets the limiter. Use a fixed delay when
the application knows when to check again.

A rate-limited poll counts as a success and resets the consecutive
error budget. It shares the key's backoff and the controller's retry
bucket with failures. Notifications during the delay coalesce without
shortening it. Even a custom limiter returning zero waits at least 1 ms.
The worker is free to handle other keys. Regular success ends polling
and clears the limiter. Polling requires watch mode.

The [live comparison](../test/integration/envtest_metrics_test.go) checks the
label-only change and the subsequent delete against upstream
controller-runtime, including the `requeue` result counter.

### Schedule a check after a successful write

The sample uses `RequeueAfter` to verify its writes. This example schedules
a fresh GET 500 ms after each successful patch. A converged object ends
the cycle. If the object still needs a patch, that patch schedules another
check. Verification reads bypass the cache, release the worker while
waiting and start with a fresh retry budget.

```sh
.build/controller-lab manager 8001 --watch --cache --workers=2 \
  --controller=messages,v1,ConfigMap,dev,message \
  --verify-after-ms=500 --isolate-errors \
  --retry-base-ms=100 --retry-max-ms=2000 --max-attempts=6
```

These settings work with `manager`, `reconcile` and the original ConfigMap
command. The manager applies them independently to each controller.

| Option | Default | Meaning |
| --- | --- | --- |
| `--reconcile-timeout-ms=N` | Off | Set a cooperative deadline for each worker attempt |
| `--verify-after-ms=N` | Off | Wait N ms before checking a successful write |
| `--retry-base-ms=N` | 100 | Delay before the first retry |
| `--retry-max-ms=N` | 60000 | Cap the exponential delay. A longer server `Retry-After` still takes precedence |
| `--retry-fast-attempts=N` | Off | Wait the base delay for the first N retries and the maximum delay thereafter. N ranges from 1 to 100,000 |
| `--max-attempts=N` | 3 | Maximum consecutive failed attempts per key including the first, from 1 to 32. Keyed requests default to unlimited. |
| `--isolate-errors` | Off | Stop retrying a failed key after a permanent error or an exhausted budget. Other keys keep running |

Use whole milliseconds from 1 to 3,600,000. The cap must be at least
the base delay. With isolation enabled a later relevant event can restart
a failed key. A one-shot run can exit successfully with failed keys.
Discovery errors and unrecoverable list or watch failures stop the run
even with per-key isolation.

For example, `--retry-fast-attempts=2 --retry-base-ms=100 --retry-max-ms=2000
--max-attempts=5` gives delays of 100, 100, 2,000 and 2,000 ms on repeated
failures. The equivalent Blood field is `RetryPolicy.fast_attempts`.
For a custom schedule set `Predicate.retry_delay` to a function of type
`fn(str, u64) -> u64`, or `Controller.RetryDelay` in Go. The callback
receives the queue key and a retry number starting at one. Return a delay
in milliseconds in Blood or a `time.Duration` in Go. The maximum caps
that delay before applying the server's `Retry-After` minimum. Use either
the callback or the fast/slow policy. Completion and fixed delays reset
the retry number.

One-shot runs wait for scheduled checks to finish. A watched controller
can open its watch while those checks are pending. A quiet watch or a
slow response to the watch request does not hold up the sample's checks.
In manager metrics, a successful attempt that schedules a check counts
as a success. Only retries after failures increment `mirror_retries_total`.

### Replace a primary queue

`--queue-driver=CONTROLLER,bounded-fifo,CAPACITY` installs a non-priority
queue for one watched controller. Capacity is 1 through 100000 distinct
keys, including active and delayed work. The queue keeps a dirty key
during a running attempt and promotes due deadlines even while every
worker is busy. An incompatible priority or storage policy fails startup.

Set `Predicate.queue_driver` to
`.Some(controller_runtime.workqueue.ObjectQueueDriver.bounded_fifo(1024))`, or supply
the callbacks in [ObjectQueueDriver](../pkg/workqueue/queue_driver.blood).
The dispatcher serializes offers, takes, completions, timer promotion
and inspection. Each controller owns its storage. The shutdown callback
releases it after workers join. Go can invoke queue shutdown concurrently
with the last completion. The [upstream queue test](../test/integration/primary_queue_driver_test.go)
and [shared host tests](../test/conformance/manager_queue_driver_test.go) cover
these paths.

### Concurrent request queues

A controller can let its source and workers share one [concurrent queue](../pkg/workqueue/README.md#concurrent-queue-drivers).
The [requests example](../examples/requests/src/main.blood) uses this path with
`--watch --concurrent-queue=requests --workers=2`.

Add `controller_runtime.workqueue` to the application's package dependencies.
Store a view of one `ConcurrentQueue<controller_runtime.RequestKey>` in the
policy, then forward each call from its `Managed` implementation.

```blood
fn request_queue(r: Policy, call: controller_runtime.RequestQueueCall) -> controller_runtime.RequestQueueReply {
    call.use_queue(r.queue)
}
```

Create a fresh, empty queue for each registration and run. The controller
can add initial and standby keys before workers start. Workers wait for
source sync and leader activation. Shutdown wakes blocked workers. Close
the queue after the manager returns. A custom queue must accept offers
before the first worker starts and service every call on the same instance.

Registration checks the two built-in queues for delayed or claimed keys,
pending work and retry history. It then reserves the queue for one
controller, even across managers. A builder that fails during setup
releases its reservation. Custom drivers can [implement the registration
hooks](../pkg/workqueue/README.md#reserve-a-queue-for-one-registration)
to enforce the same checks.

This path requires a watched, cached controller with shared informers.
For an object reconciler, the queue still holds namespace and name. The
worker reads the latest eligible image from the shared cache. If two edits
arrive while a PATCH is in flight, one subsequent attempt sees the latest
edit. An ordinary edit needs no extra GET. A retry or verification can
read the live object and check its UID. A delete or replacement invalidates
the old work. An image without a UID cannot authorize a write.

To try the same path with an object reconciler, select one registration in
[controller-lab](../cmd/controller-lab/src/main.blood).

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --controller=messages,v1,ConfigMap,dev,message \
  --concurrent-queue=messages --workers=2
```

The [snapshot tests](../test/conformance/snapshot_queue_test.go) cover
deadlines, deletions, replacement and retries. The [local API test](../test/integration/envtest_snapshot_queue_test.go)
holds a PATCH while an independent key finishes and two edits coalesce.

The queue owns capacity, duplicate suppression, delayed work and retry
history. Leave controller retry, storage and reconcile-rate settings at
their defaults. The FIFO path rejects priority flags. Neither concurrent
driver applies a server retry floor.
[Periodic resync](#periodic-reconciliation), attempt deadlines and
reconcile metrics still work. With a metrics listener enabled,
`--concurrent-queue-metrics` also exports [queue measurements](observability.md#measure-concurrent-queues)
for built-in drivers. Custom drivers supply their own metrics. The [shared tests](../test/conformance/concurrent_queue_test.go)
cover cancellation, duplicate offers, retries and startup validation.

### Prioritize concurrent work

Use `--concurrent-priority-queue=NAME` on a watched request or snapshot
controller. For example, give urgent resources an integer annotation and
run the [request example](../examples/requests/README.md).

```sh
.build/requests 8001 v1 Pod dev --watch --workers=2 \
  --concurrent-priority-queue=requests --priority-annotation=ops.example/priority
```

Larger priorities run first. A promotion joins the end of the new class.
A second offer keeps the higher priority and the earlier ready time, so
a new event can wake a delayed key. An in-flight key still has one owner.
Its next attempt waits for that owner to finish. Running workers are never
preempted.

Use a `ConcurrentPriorityQueue<controller_runtime.RequestKey>` for the
policy's queue and forward each request with `call.use_priority_queue(r.queue)`.
The controller passes the dispatched priority to the callback. See
[change priority on requeue](#change-priority-on-requeue) to override it
for a scheduled check or a failed attempt.

See the [workqueue API](../pkg/workqueue/README.md#concurrent-priority-queue),
[upstream timing comparison](../test/integration/concurrent_priority_test.go)
and [shared host tests](../test/conformance/concurrent_priority_test.go).

### Reusing the queue

For producers and workers in separate tasks, use
[`ConcurrentQueue.new<K>()`](../pkg/workqueue/README.md#concurrent-workers).
It exposes the worker operations of client-go's `TypedRateLimitingInterface`.
Workers may schedule future offers while a key is in flight. They must call
`done` once per successful `get`. See the [client-go comparison](../test/integration/concurrent_workqueue_test.go).
Managed typed workers can [call a shared queue directly](operators.md#concurrent-typed-queues).
The default object queue still runs storage callbacks on one dispatcher.

[`controller_runtime.workqueue.Queue`](../pkg/workqueue/queue.blood) accepts string keys and
has no Kubernetes or HTTP dependencies. One dispatcher owns its state.
Create it with `Queue.new()` or `Queue.with_policy(policy)`. Call `add(key)`
on each notification, then `take(now)` as workers become available.
For each dispatched key, call
`finish(key)` on success, `finish_after(key, now, delayMs)` for a successful
delayed requeue, `poll_with(key, now, .None)` for rate-limited polling,
or `retry(key, now, minimumDelayMs)` on a transient
failure. Use `retry_with(key, now, minimumDelayMs, .Some(delay))` for a
custom delay function. A failed retry request signals an exhausted budget or an invalid
key. Use monotonic nanoseconds for `now` and `next_deadline()`.

[`TypedQueue.new<K>()`](../pkg/workqueue/typed_queue.blood) and
`TypedQueue.with_policy<K>(policy)` use the same scheduler for keys that
implement `Eq`, `std.Hash` and `std.Clone`. Keep equality and hashing
stable while a key is pending. Call `add_priority(key, priority)` to
choose a priority. `take(now)` returns an optional `TypedItem<K>`.
Return that item to `finish`, `finish_after`, `poll` or `retry` on the same
queue. Set `item.requeue_priority` to `.Some(value)` before scheduling
a follow-up to replace the current priority. A plain `finish` ignores
the field. An earlier dispatch or a modified key cannot complete a later
attempt. A false result indicates a stale item or, for `retry`, an
exhausted budget. `promote(now)` makes due timers ready ahead of fresh
arrivals when all workers are busy. The [queue contract](../test/reference/typed_contract_queue_test.go)
compares Go and Blood on 12,340 actions using composite keys.

The [worker pool](../pkg/client/transport/pool.blood) shows how to move keys and results
between tasks using channels. Within one namespace the queue key is the
object name. Wildcard registrations use `namespace/name`.

## Periodic reconciliation

A discovered watch with a cache can set `--sync-period-ms=N` or
`Registration.sync_period_ms`. An explicit value overrides the
[cache resync policy](cache.md#set-cache-resync-periods). With neither
setting, periodic reconciliation is off. Choose 1 through
86,400,000 milliseconds. For example, `--sync-period-ms=60000` revisits
the current eligible roots once a minute, even on a quiet stream.
Use a [secondary watch period](manager.md#revisit-a-quiet-secondary-watch)
to run ownership and mapping handlers independently of this root timer.

A tick uses the local snapshot. It issues no LIST and leaves the watch
cursor unchanged. Each synthetic update passes the same object as old
and new, so a change-only predicate can suppress it. The keyed example
still performs its own live GET. Resync pauses during a relist and missed
ticks coalesce. Workers wait for activation on a warm standby.

The default dispatcher revisits idle keys. Existing retries and
scheduled verifications keep their deadlines. A concurrent queue
receives an ordinary Add for each eligible key. It can wake a delayed key
or mark a busy key for one follow-up. Keyed requests keep independently
scheduled alarms. For snapshots, a fresh image supersedes the earlier
authorization for a retry or verification GET. An obsolete alarm alone
cannot trigger a live read. The [local API comparison](../test/integration/envtest_concurrent_resync_test.go)
checks that periodic work uses one LIST and one WATCH.

## Stream the initial cache

Add `--watch-list` to a shared, cached manager in watch mode, or set
`Manager.watch_list` in Blood and `Manager.WatchList` in Go. The
`operator`, `requests` and `rollout` commands share their caches
automatically in watch mode.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers --watch-list \
  --controller=messages,v1,ConfigMap,dev,message --list-page-size=250
```

Each distinct feed requests initial events with its usual scope,
selectors and representation. It accumulates the initial objects privately
and waits for the annotated end bookmark. No shared controller starts
until all static feeds have a complete snapshot. Subsequent changes on
each open response flow into the normal cache. Dynamic subscriptions
synchronize on demand. A clean disconnect after synchronization resumes
from the latest complete resourceVersion.

If a live watch expires, only that feed starts a replacement stream.
The manager sends `sendInitialEvents=true` with `NotOlderThan` and the last
complete resourceVersion. If that revision has also expired, the manager
tries once without it. It keeps the old snapshot available for comparison
and marks the feed unready until a complete replacement arrives. An
incomplete replacement cannot publish objects or advance the cursor.

An unsupported snapshot request (HTTP 400 or 422), expiry without a
cursor, timeout or EOF before the end marker falls back to paginated
LIST followed by WATCH. That feed keeps using ordinary relists afterward.
Authorization failures and invalid initial objects stop the feed. Keep both
`list` and `watch` permissions for recovery. The [shared tests](../test/conformance/manager_watch_list_test.go)
cover fallback and [the live informer test](../test/integration/envtest_protobuf_informer_test.go)
compares both startup modes with the pinned client.

The [Greeting test](../test/integration/envtest_manager_stream_test.go) and
[rollout test](../test/integration/envtest_rollout_test.go) deliberately withhold
LIST permission to detect an unexpected fallback. They run the same
operator lifecycles against the upstream manager and both project hosts.

## List paging and recovery

Set `--list-page-size=N` (1 through 2,147,483,647) or
`Registration.list_page_size` to bound each discovered controller LIST.
The default leaves the page size to the server. Paging also applies to
secondary sources and relists. A controller publishes a snapshot only
after every page has arrived at one resourceVersion. Repeated continuation
tokens and inconsistent versions fail the list.

If a continuation expires with HTTP 410, the controller discards every
unpublished page and starts again from the first request. Three snapshot
attempts are allowed. Each page separately retries transport failures,
429 and 5xx responses up to three attempts with the same delays as watch
recovery. Cancellation interrupts these waits. The generic client leaves
retry decisions to the caller.

## Watch mode

Without flags, the process exits after one pass. Append `--watch` to keep
following changes. For example, with a disposable API endpoint listening on
port 8001, run **one** of these commands after building the binaries.

```sh
.build/reference 8001 sample --watch --workers=4
.build/controller-lab 8001 sample --watch --workers=4
```

The controller starts a [Kubernetes watch](https://kubernetes.io/docs/reference/using-api/api-concepts/#efficient-detection-of-changes)
from the initial list's `resourceVersion` with the same namespace and label
selector. An added or modified event passes through the cache filter when
enabled, or queues a fresh read by default.
Deletion events and bookmarks advance the watch position without a write.
On clean end of stream, the controller reconnects from the last processed
version. The [watch decoder](../pkg/cache/watch.blood) handles consecutive JSON
objects, multiline objects and partial reads. A disconnect partway through
an object resumes from the last complete event. A 410 response or expiry
event on the watch starts a new list.
A 410 on an individual object read still fails the run.

Discovered controllers retry transient transport errors, HTTP 429 and
5xx responses, and corresponding watch ERROR events. Three consecutive
failed attempts exhaust the budget. The first two delays start at 100 ms
and 200 ms and respect a longer `Retry-After` or
`details.retryAfterSeconds`. A completed event or bookmark advancing
the cursor resets the budget. An expired cursor triggers a new list.
Workers continue to run during reconnects. A malformed complete event or
authorization failure still stops the stream. The generic client watch
is a single stream. The original positional ConfigMap loop retains its
own error handling.

An unhandled error, including an authorization failure or exhausted retries,
ends the process with a nonzero exit code. For multiple replicas, use the
[manager with leader election](lifecycle.md#run-replicas-with-leader-election).
Use `make test-watch` to try the original ConfigMap loop
without a cluster. The fixture keeps the stream open while it waits for the
controller's next request, then uses a terminal error to end continuous runs.
