# mirror.workqueue

Use this [package](package.blood) for keyed work without a Kubernetes
client. It has no package dependencies. The release checks also test
it in an isolated workspace.

The [queue](queue.blood) coalesces repeated events. If an event arrives
while a key is being processed, finishing that key makes one more
reconciliation available.

```blood
let q = mirror.workqueue.Queue.new()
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
