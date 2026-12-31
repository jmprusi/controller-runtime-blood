# controller_runtime.workqueue

Use this [package](package.blood) for keyed work without a Kubernetes
client. It has no package dependencies. The release checks also test
it in an isolated workspace.

## Concurrent workers

Use [ConcurrentQueue](concurrent_queue.blood) for independent producers
and workers. Its blocking `get` returns `None` after shutdown once the
ready queue is empty. A cancelled wait reports `std.tasks.Cancelled`.
Pair each successful `get` with exactly one `done`, including on failure.

```blood
let q = controller_runtime.workqueue.ConcurrentQueue.new<str>()
defer controller_runtime.workqueue.ConcurrentQueue.close(move q)
q.add("dev/hello")
let .Some(key) = q.get()? else { return }
q.add(key)
assert q.len() == 0
assert q.done(key)
q.shut_down()
assert q.get()? == .Some("dev/hello")
assert q.done(key)
assert q.get()?.is_none()
```

Multiple offers for an active key produce one follow-up when the worker
calls `done`. `len` counts only ready items. A future `add_after(key, ms)`
survives an immediate offer. The earliest positive deadline wins. The
queue uses one [indexed timer](concurrent_delays.blood) per delayed key
and wakes blocked readers when that deadline moves earlier.

`add_rate_limited` advances the key's retry history. Call `num_requeues`
to enforce a retry budget and `forget` after success or terminal failure.
Forgetting a key leaves its scheduled work intact. `new` starts at 5 ms,
caps exponential delays at 1,000 seconds and shares 10 tokens per second
with a burst of 100. `with_policy<K>` configures the delays and bucket.
Workers decide when to give up, so `RetryPolicy.attempts` does not apply.

`shut_down_with_drain` rejects new work and waits for in-flight keys.
`shut_down` releases a waiting drain. Both leave buffered items available.
Join all users before `close`. Use `str`, `u64` or a portable key that
implements `Eq`, `std.Hash` and `ConcurrentKey.owned_key`. See the
[concurrency tests](concurrent_queue_test.blood) for task scopes, colliding
keys, cancellation and a 10,000-key example.

## Concurrent priority queue

Use [ConcurrentPriorityQueue](concurrent_priority.blood) to keep delayed and
rate-limited offers in the same queue as immediate work.

```blood
let q = controller_runtime.workqueue.ConcurrentPriorityQueue.new<str>()
defer controller_runtime.workqueue.ConcurrentPriorityQueue.close(move q)
q.add_with_opts("dev/widget", controller_runtime.workqueue.AddOpts { priority: 10 })
if q.get_with_priority()? is .Some(item) {
    defer { let _ = q.done(item.key) }
    q.forget(item.key)
}
q.shut_down()
```

Larger signed priorities run first. Equal priorities keep arrival order.
Overlapping offers combine the highest priority and earliest deadline.
`AddOpts.after_ms` delays an offer and `rate_limited: true` advances the
key's retry history. If both specify a delay, the shorter delay wins.
`forget` resets the retry count without cancelling an outstanding offer.
`len` counts ready offers, including a ready follow-up that still needs
the current worker to call `done`. Shut down the queue to wake waiters
and join workers before closing it. See the [timing tests](concurrent_priority_test.blood).

## Concurrent queue drivers

`ConcurrentQueue<K>` implements [ConcurrentDriver](concurrent_driver.blood).
Pass it to `TypedController.run_concurrent` or to a managed typed route.
Pass a `ConcurrentPriorityQueue<K>` in its place to order the work by
`TypedRequest.priority`. A third-party typed queue can implement
`queue_offer(q, key, opts)` to accept `AddOpts` and `queue_take(q)` to return
a `PriorityItem<K>` with the dispatched key and priority. The default methods
delegate to the FIFO calls and return priority zero. See [typed workers](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/operators.md#concurrent-typed-queues)
for retries and shutdown.

For a watched, cached request or object controller, pass a fresh empty `ConcurrentQueue<RequestKey>`
to `RequestQueueCall.use_queue` from `Managed.request_queue`. Supply a separate
queue for each registration with shared informers. A snapshot worker looks
up the key in the cache when work starts. A replaced UID or deleted object
cannot be used for a delayed write. An application can implement the trait
to store and schedule its own work.
The source and workers call the driver concurrently. Keep each claimed key
exclusive until `queue_done` and coalesce intervening offers. Wake blocked
calls from `queue_shut_down` without waiting for workers to finish.
Report only ready keys from `queue_len`. Exclude running and delayed work.
The caller owns the queue and releases its storage after all workers join.

### Measure work in a managed queue

Set `manager.concurrent_queue_metrics = true` with the manager’s metrics
listener enabled to observe built-in concurrent drivers. FIFO and priority
queues publish one aggregate depth with `priority=""` by default. Select
`manager.concurrent_priority_metrics = true` to track promotions without
changing arrival counts. For a standalone priority queue, attach a
`std.sync.Mutex.new(ConcurrentMeter.by_priority())` slot with
`queue_attach_metrics` before observing samples. A FIFO queue attached to
such a slot still reports aggregate depth.
After retirement, draining buffered keys leaves the published counters
and cleared gauges [unchanged](concurrent_metrics_test.blood). A delayed
item enters ready depth when its timer matures. A dirty key waiting for a
busy worker counts once. The manager retires running gauges after workers
join and keeps totals for the run.

A wrapper around a built-in queue must forward `queue_attach_metrics` and
`queue_wait_metrics` to the same queue to share that instrumentation.
The wait hook runs in a cancellable task and must also return on shutdown.
A custom driver that uses the default hooks continues to supply its own
measurements. The [operator guide](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/observability.md#measure-concurrent-queues)
describes the metric names and labels.

### Reserve a queue for one registration

A ready length of zero can hide a delayed or checked-out key. Both built-in
queues [check for hidden work](concurrent_registration_test.blood) before a
manager reserves them for a request or snapshot controller. The reservation
lasts for the registration. Do not share that queue with other consumers.

An existing custom `ConcurrentDriver` checks shutdown and length by default.
To enforce exclusive use, implement three methods on the same queue instance.

| Method | Contract |
| --- | --- |
| `queue_ready_for_registration` | Inspect without consuming work. Reject stopped queues, pending timers, active keys, remaining retries and existing reservations. |
| `queue_claim_registration` | Check again and reserve atomically. Return false on conflict without changing the owner. |
| `queue_rollback_registration` | Undo a successful reservation if a later builder step fails. Preserve the queued data. |

A wrapper must forward the methods to use its inner queue's reservation.
Standalone typed workers can consume a preloaded queue and skip these
registration checks.

## Single dispatcher

The [queue](queue.blood) coalesces repeated events. If an event arrives
while a key is being processed, finishing that key makes one more
reconciliation available.

```blood
let q = controller_runtime.workqueue.Queue.new()
q.add("dev/hello")
assert q.take(0) == .Some("dev/hello")
q.add("dev/hello")
q.add("dev/hello")
assert q.finish("dev/hello")
assert q.take(0) == .Some("dev/hello")
assert q.finish("dev/hello")
assert q.pending() == 0
```

Give one dispatcher ownership of the mutable queue. Workers report
completion to that dispatcher. Pass monotonic nanoseconds as `now` and
milliseconds for retry and requeue delays. Use `finish` for success,
`finish_after` for a delayed follow-up and `retry` for a failed attempt.
See [rate limiting](queue_rate_limiter.blood), [priority](queue_priority.blood)
and the [bounded FIFO examples](queue_driver_test.blood).
