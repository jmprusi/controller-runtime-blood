# Reconcile Kubernetes keys

The [read-only controller](src/main.blood) queues one key per selected
object and performs a live GET for each attempt. A deletion or an object
missing from a relist also produces a key. The GET may find a replacement
with the same name. The callback treats a missing object as success.

Use an isolated test API and disposable credentials. The pinned Blood TLS
package is pre-alpha and unaudited.

## Run the example

Build from the checkout with `make requests`. These examples use a
loopback test API on port 8001.

```sh
.build/requests 8001 v1 Pod dev --metadata-only
.build/requests 8001 apps/v1 Deployment dev --watch \
  '--selector=app in (web,worker)' --event-filter=generation --event-filter=labels
.build/requests 8001 v1 Pod '*' --watch --metadata-only \
  --enqueue-key=dev/web --enqueue-key=qa/worker --enqueue-after-ms=500
.build/requests 8001 v1 Node - --watch --enqueue-key=node-a
```

The namespace argument accepts a single namespace, `'*'` for all namespaces
or `-` for a cluster-scoped kind. Without `--watch` the command processes
the initial list and drains its queue. Both host binaries also accept
`requests` before the endpoint. See [endpoint modes](../../docs/client.md#transport-and-credentials).

## Map another kind to root names

Use `--map-request` to enqueue names directly from a secondary watch,
including missing objects and objects excluded by the root selector.

```sh
.build/requests 8001 v1 ConfigMap dev --watch --selector=watched=yes \
  '--map-request=v1,ServiceAccount,metadata.annotations["lab.example/request"]'
```

A ServiceAccount update now queues the previous and current ConfigMap
names in the same namespace. The secondary requires LIST and WATCH.
Duplicate values in one event give one request. A deleted ServiceAccount
still supplies its last target. See the [mapper API](../../docs/operators.md#map-a-secondary-event-to-a-request).

## Choose what to read

- `--metadata-only` requests Kubernetes partial metadata for LIST, WATCH
  and every live GET. If the server returns full JSON, the client retains
  only metadata. Annotations can still contain sensitive information.
  The controller needs discovery, list, get and, in watch mode, watch
  permissions on the selected kind.
- `--selector=LABELS` and `--field-selector=FIELDS` limit the server-side
  list and watch. For example, `--field-selector=spec.nodeName=worker-a`
  selects Pods on one node. Explicit GET requests remain unfiltered. Repeat
  `--event-filter` with distinct values from `generation`, `labels`,
  `annotations` and `resource-version` to queue updates matching any
  selected field. Initial objects, creations, replacements, the start of
  deletion and removals still enqueue. Filtered updates refresh the cache.
- `--read-dependency=v1,Service,settings` reads one dependency in the root
  namespace. `--list-dependency=v1,Service` reads the collection. Both
  require `--watch`. A cold read starts a scoped informer and resumes on
  sync. Use `--bypass-cache=v1,Service` for live requests to an otherwise
  unwatched kind, or `--bypass-static-cache=v1,Pod` for a Pod dependency
  on an unfiltered, full Pod feed. The static watch keeps running.
  The example reads dependencies only for the observed root UID.
- With `--watch`, each `--enqueue-key` adds a key once after initial sync,
  even if absent from the cache or excluded by the selector. Use `NAME`
  for a single namespace or cluster scope and `NAMESPACE/NAME` for `'*'`.
  Repeated keys coalesce. `--enqueue-after-ms=N` delays this batch by
  1 to 3,600,000 milliseconds. The watch continues after the batch.

To supply your own keys, implement `Managed.source` and call
[`RequestEmitter.emit(namespace, name, priority)`](../../pkg/source/requests_source.blood).
The example's `Schedule` waits on a cancellable timer. A source can also
receive keys from an application channel. Emitted keys share the watch
queue, including its per-key backoff.

Use `--reconcile-timeout-ms=2500` for a 2.5 second deadline on each
read attempt. A stalled request can retry without canceling the watch
or blocking another worker. [Timeout behavior](../../docs/controllers.md#set-a-deadline-for-each-attempt)
includes the effect on retries and metrics.

HTTP 400 retires a key until a new event. Other errors retry independently
with exponential backoff. Set `--max-attempts=N` to cap consecutive
errors for a key. In watch mode, `--verify-after-ms=N` schedules another
read after each successful GET that found an object.

### Share a queue across workers

```sh
.build/requests 8001 v1 Pod dev --watch --concurrent-queue=requests --workers=2
```

The source and workers use one queue of namespace and name pairs. Events
for an in-flight key coalesce into one follow-up. This mode requires
`--watch` and uses the queue's own retry policy. Add `--sync-period-ms=60000`
to offer each eligible cached key once a minute without a new LIST.
Leave controller rate limits, retry and other queue options unset.

To choose which waiting key runs next, use the priority queue. An
annotation of `10` runs ahead of `0`. A promotion leaves an active
worker in place and changes the priority of the pending follow-up.

```sh
.build/requests 8001 v1 Pod dev --watch --workers=2 \
  --concurrent-priority-queue=requests --priority-annotation=ops.example/priority
```

See the [queue contract](../../docs/controllers.md#concurrent-request-queues)
to provide your own driver.

### Poll until a label matches

```sh
.build/requests 8001 v1 ConfigMap dev --watch --metadata-only \
  --event-filter=generation --requeue-until-label=lab.example/ready=yes \
  --retry-base-ms=500 --retry-max-ms=8000
```

Each successful GET with a missing or different label returns
`ReconcileResult { requeue: true }`. The next read uses the per-key
rate limiter. The example stops polling once the label matches or the
object disappears. A value of `KEY=` requires the key to exist with an
empty value. A successful poll clears the consecutive error count, so
`--max-attempts` never limits how long the controller can wait for
readiness. Use one of `--requeue-until-label` and `--verify-after-ms`
at a time.

Add `--requeue-priority=-10` to let normal live work run ahead of another
poll or retry. This signed 32-bit value also applies to checks scheduled
with `--verify-after-ms`. To clear an inherited priority, use
`--requeue-priority=0`. Omitting the flag keeps the dispatch priority.
The flag requires `--watch` and either the default queue or
`--concurrent-priority-queue=requests`. It leaves the retry delay unchanged.
See [priority on requeue](../../docs/controllers.md#change-priority-on-requeue)
for the corresponding Blood fields.
