# Health, readiness and shutdown

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Structured reconciliation logs](#structured-reconciliation-logs)
- [Admission decision logs](#admission-decision-logs)
- [Watch recovery logs](#watch-recovery-logs)
- [Prometheus metrics and Kubernetes Events](#prometheus-metrics-and-kubernetes-events)

To bound shutdown work across all registrations, see
[Set a manager shutdown deadline](webhooks.md#set-a-manager-shutdown-deadline).

The optional probe server accepts `--health-probe-bind-address=127.0.0.1:PORT`
on IPv4 loopback only. Omit the flag or pass `0` to disable it. The manager
binds the port before API discovery. A bind error prevents all writes.

| HTTP request | When it returns 200 |
| --- | --- |
| `GET /healthz` | The manager is serving probes, including during discovery |
| `GET /readyz` | Every controller has loaded its current snapshot and the manager holds the Lease if election is enabled |

Set `--liveness-endpoint-name=/operator/live` and
`--readiness-endpoint-name=/operator/ready` to move the checks, including
their named subpaths. Blood exposes `manager.liveness_endpoint_name` and
`manager.readiness_endpoint_name`. Empty library fields keep the defaults.
Use distinct absolute paths up to 255 bytes with unreserved ASCII segments,
no empty or dot segments and no trailing slash. The endpoints cannot
contain each other or use the `/metrics` subtree. The old paths stop serving.

Readiness returns 503 during startup, while a requested informer loads
its first list and while a controller replaces an expired snapshot.
A normal watch reconnect keeps the snapshot ready.
Workers can still have outstanding repairs when readiness returns 200.
The listener is intended for local checks. A kubelet connecting to a Pod IP
cannot reach a loopback listener directly.

Register additional checks with `--health-check=NAME,CHECK` or
`--ready-check=NAME,CHECK`. Use a unique DNS label per endpoint.
For example, `--ready-check=initial-write,reconciled,web` requires
controller `web` to complete a successful reconciliation. The other
built-ins are `ping`, `cache`, `leader` and `controller,NAME` for one
controller's synchronization state.

`GET /readyz/initial-write` runs just that check. `GET /readyz?verbose`
reports each result and still requires all caches to be ready.
`/healthz/NAME` and `/healthz?verbose` provide the same views for liveness.
A failing check returns 503 and an unknown check returns 404.

Use `--probe-compat` to match controller-runtime's health check format
(`manager.probe_compat` in Blood and `Manager.ProbeCompat` in Go). A
success returns `ok`. An aggregate failure returns 500 and a sorted report
with the reason withheld. Add `?verbose` to get the report on success too. For
example, `/readyz?verbose&exclude=initial-write&exclude=other` skips
the specified checks for one request. A named path always runs its check.
If there are no configured checks the handler supplies `ping`.

The manager still requires caches to sync for aggregate readiness. No
exclusion can remove this safeguard. It ignores non-printable or oversized
exclusion names. The default probe mode accepts GET only. Compatibility mode
runs checks for ordinary HTTP methods, including POST and HEAD. HEAD sends
no body. Probe request bodies are limited to 64 KiB. CONNECT and protocol
upgrades are unsupported. Metrics remain GET-only. See the [routing comparison](../test/integration/envtest_probe_routing_test.go)
and [live manager test](../test/integration/envtest_manager_add_test.go).

For a custom check, register `manager.add_readyz_check(name, .Custom)?` or
`manager.add_healthz_check(name, .Custom)?`. Supply a [HealthChecks
layer](../pkg/healthz/probes.blood) and use `Manager.serve_with_checks`,
`serve_operators_with_checks` or `serve_requests_with_checks`.
The callback gets a snapshot of leadership, pending informers, cache
readiness and per-controller activity and outcomes.

Send SIGINT (Ctrl+C) or SIGTERM to stop the manager. It cancels discovery,
watches, pending retries and in-flight requests, closes the probe listener,
waits for its tasks and exits successfully. A fatal controller error still
exits nonzero. Cancellation cannot undo an API write that the server has
already accepted.

## Structured reconciliation logs

Enable `--log-reconciles` on `operator`, `manager` or `assignments` for
one JSON record per line on stderr. Use `--log-field=KEY=VALUE` repeatedly
for public tags. For example, on a local fixture run

```sh
.build/controller-lab operator 8001 dev --watch --workers=4 \
  --log-reconciles --log-field=region=test
```

Follow `reconcileID` from `start` through any `application` records to
`finish`. Every retry gets a new ID. The final record carries `result`,
`elapsedNanos`, `terminal` and `timedOut`. Object callbacks include the
controller, namespace and name. The typed target worker uses its own ID
and controller name and leaves namespace and name empty to avoid
serializing an arbitrary application key. The projection still identifies
the source object.

For a custom sink, lend a `std.sync.Channel<controller_runtime.ReconcileLog>`
to `manager.log_sink` and set `manager.log_fields` before serving. In the
callback, `api.reconcile_context()` returns the optional identity and
`api.log_reconcile("child-ready", fields)` submits a public event. A
[managed typed worker](../examples/stream/src/managed.blood) can use
`route.run_managed_with_context(api, input, name) { key, logger => ... }`.
The borrowed `logger` exposes those same two methods for that attempt.
The [context](../pkg/log/reconcile_log.blood) is an owned copy.

### Choose a destination per attempt

Register a bounded channel before starting the manager. After registering
a controller, give it a fixed [log plan](../pkg/log/log_constructor.blood).
For a typed worker use the stage name `jobs/typed`. Its projection keeps
the name `jobs`.

```blood
let audit = std.sync.Channel.new<controller_runtime.ReconcileLog>(256)
defer std.sync.Channel.release(move audit)
manager.add_log_sink("audit", audit)?
let plan = controller_runtime.ReconcileLogPlan { destination: "audit" }
plan.fields.insert("component", "scheduler")
manager.set_log_plan("jobs/typed", move plan)?
```

Read the channel from another task. The manager borrows up to 32 named
channels. Keep them open until shutdown. An empty destination selects the
default sink. Set `disabled: true` to suppress a stage.

A custom `Managed` policy can implement `log_constructor` to choose a plan
per object or request. It receives the controller name, API version, kind,
namespace and name. Workers call it concurrently, once per attempt when
logging is enabled. A fixed plan overrides the callback. A missing destination or invalid
field in a dynamic plan drops the attempt's logs. There is no fallback sink.
Invalid fixed plans fail configuration.

For typed work, use `route.run_managed_with_log_constructor` or
`route.run_managed_concurrent_with_log_constructor`. The constructor gets
the application key and returns a `ReconcileLogPlan`. It runs once per
logged attempt, including retries. The runtime never formats the key for
you. Select only fields safe to record. A fixed `NAME/typed` plan takes
precedence. Constructors can run concurrently and should return promptly.
The callback deadline starts after construction, matching upstream.
Elapsed metrics include construction time. The [timing test](../test/reference/typed_log_test.go)
checks that a slow constructor leaves the full callback budget available.

The [assignment worker](../examples/stream/src/managed.blood) uses
`--log-reconciles --log-constructor=assignments/typed,shard` to add a
decimal `shard` field to typed records. The projection keeps its own
plan. The [shared cases](../test/conformance/typed_log_constructor_test.go)
check large adjacent shard numbers, retry and timeout records, and
redaction.

For a child logger, call `api.reconcile_logger()` in an object callback or
use the typed worker's `logger`. `logger.with_values(fields)` returns an
optional handle. Its fields apply only to that child and descendants.
[Native tests](../pkg/log/log_constructor_test.blood) cover routing, overload
and isolation between siblings.

With `--log-reconciles`, `--log-constructor=NAME,resource` adds the public
fields `controllerGroup` and `controllerKind`. Core resources use `core`.
`--log-constructor=NAME,off` disables the named stage. Supply at most one
choice per registered stage. See the [shared cases](../test/conformance/log_constructor_test.go).

Keep tags free of secrets. Event identifiers and tag names start with an
ASCII letter and allow letters, digits, dot, underscore and hyphen, up to
63 bytes. Each record allows 16 distinct tags across all field sources, with
1–128 printable ASCII bytes per value. Invalid, duplicate or unavailable
application records return `false`. Logging is best effort. The CLI uses
a 256-record channel and drops records under pressure so a slow log
consumer cannot hold up reconciliation. Logs omit object bodies,
credentials and raw errors. Standalone queues do not install a manager
logger.

## Admission decision logs

Add `--log-admission` to `webhook`, or to `manager` or `operator` when
serving webhooks. Each successfully encoded AdmissionReview decision
produces a JSON record on stderr. The server assigns a new `admissionID`
per invocation. It includes the request UID only when it is a canonical
UUID. Records also carry the operation, registered API version and kind,
`allowed` and `patched`. They omit the object, namespace, user identity,
headers, patch, warnings and decision text. Conversion, health checks
and malformed reviews produce no decision records. A logged decision
does not guarantee delivery of its HTTP response.

In a custom handler, set `WebhookServer.admission_logs` to a borrowed
channel of [AdmissionLog](../pkg/log/admission_log.blood). Use
`req.respond_with_context(decision, request)?` after parsing the
AdmissionReview to associate the response with the current
`WebhookRequest`. The original `req.respond(decision)?` stays silent.
The CLI shares one bounded writer with the other log modes. See the
[live audit comparison](../test/integration/envtest_admission_context_test.go)
and [backpressure tests](../test/conformance/webhook_admission_logs_test.go).

### Choose fields for each admission request

Keep `--log-admission` alone to retain the original record format.
Add `--admission-log-constructor=operation` to include a nested `fields`
object. A create of a Greeting adds `{"operation":"CREATE","kind":"Greeting"}`
inside it. Select `off` to suppress these decisions while leaving other
log streams enabled. Both modes require a webhook and `--log-admission`.

In Blood, `WebhookServer.admission_log_mode` selects `.Standard`, `.Operation`
or `.Off`. To choose application fields in the handling task, pass a
constructor to `req.admission_log_with`. Its `AdmissionLogInfo` input contains
the operation, registered version and kind, and the same sanitized UID
as a decision record. The plan adds application fields or disables logging
for that request. Only include public values. A constructor does not
receive the request headers, payload or decision text.

In a handler with a parsed `req`, the HTTP context `request` and a
`decision`, a constructor can capture the local policy.

```blood
let region = "west"
let entry = req.admission_log_with(request) { info =>
    let plan = controller_runtime.AdmissionLogPlan {}
    plan.fields.insert("region", region.clone())
    plan.fields.insert("verb", info.operation.clone())
    plan
}
let reply = controller_runtime.AdmissionDecisionLog.respond(move entry, decision)?
```

Call `entry.add_fields(fields)` or `entry.disable()` before responding.
The response consumes its entry. Without a sink or in `.Off` mode the
constructor never runs. The [native tests](../pkg/log/admission_log_constructor_test.blood)
show these cases and what happens when fields collide.

Use up to 16 fields. Keys start with an ASCII letter and contain up to 63
letters, digits, periods, underscores or hyphens. Values contain 1 to 128
printable ASCII characters. A duplicate key, invalid field or full channel
drops the record and leaves the admission result unchanged.

The [upstream comparison](../test/integration/admission_log_constructor_test.go)
checks which logger the handler receives. The [shared tests](../test/conformance/admission_log_constructor_test.go)
exercise concurrent requests and the [local API test](../test/integration/envtest_admission_log_constructor_test.go)
covers actual admission decisions.

## API warning codes

Pass `--log-api-warnings` to `controller-lab manager` to receive a JSON
line on stderr for each accepted Kubernetes Warning header value. It
works for single runs and watches. The flag is off by default.

```json
{"event":"api-warning","code":299}
```

The code comes from the Warning header. A successful request can produce
several of these records. Agent names and messages are intentionally
omitted because they can contain sensitive data. This stream shares the
bounded writer used for reconciliation logs. In an operator, use the
[manager inbox](client.md#receive-manager-warnings) to inspect the full
records in memory.

## Watch recovery logs

Use `--log-watch-errors` with `--watch` on `manager`, `operator` or
`assignments` to report watch failures on stderr. This option works
alone or alongside `--log-reconciles`. A shared watch emits one
record each time its watch loop handles a failure, regardless of subscriber
count. The transport can retry an HTTP handshake before the loop sees
the result. Those [intermediate attempts](../test/conformance/api_watch_retries_test.go)
contribute to REST retry metrics without separate watch log records.

```json
{"event":"watch-error","apiVersion":"lab.example/v1","kind":"Greeting","namespace":"dev","code":410,"action":"relist"}
```

`retry` keeps the cursor, `relist` replaces the snapshot and `stop`
ends recovery. Code zero covers transport, decoding and incomplete
initialization failures. Normal EOF, cancellation, ordinary LIST failures
and discovery errors do not produce watch records. The record omits the
URL, selector, resource version, object and raw server diagnostics. The
CLI shares a bounded channel across both logging modes. Applications
can borrow their own channel through `manager.watch_errors` to receive
[WatchError](../pkg/cache/watch_errors.blood) directly. The [live test](../test/integration/envtest_watch_errors_test.go)
injects 429, 503 and 410 in sequence, then requires successful reconciliation
of a newly created resource.

To receive a synchronous callback before retrying an initial LIST or a
rejected watch, use [informer recovery](cache.md#recover-after-a-list-or-watch-failure).
Choose one mode per manager.

## Prometheus metrics and Kubernetes Events

These features are independent and disabled by default. This example
uses the local test API on port 8001 and shares one listener for
`/metrics`, `/healthz` and `/readyz`.

```sh
.build/controller-lab manager 8001 --watch --cache --workers=4 \
  --controller=messages,v1,ConfigMap,dev,message \
  --health-probe-bind-address=127.0.0.1:8081 \
  --metrics-bind-address=127.0.0.1:8081 --record-events
```

Set different ports to isolate the two HTTP services. Each address accepts
only `127.0.0.1:PORT` or `0` (disabled). A bind failure stops startup before
discovery. Scrape `GET /metrics` using the
[Prometheus text format](https://prometheus.io/docs/instrumenting/exposition_formats/)
version 0.0.4. The per-controller `mirror_*` metrics below use a
`controller` label containing the registration name. Object names,
namespaces, values and error messages never become labels.

| Metric | What it measures |
| --- | --- |
| `mirror_manager_leader` | 1 when elected or election is disabled, 0 on standby |
| `mirror_controller_ready` | 1 after the controller loads its complete snapshot, 0 while listing |
| `mirror_active_workers` | Workers currently reconciling an object |
| `mirror_reconcile_total` | Completed attempts by `result`, either `success` (including no change) or `error` |
| `mirror_retries_total` | Retries actually scheduled |
| `mirror_patches_total` | Successful patches and applies, excluding dry runs |
| `mirror_events_total` | Event outcomes by `result`, either `sent`, `failed` or `dropped` |

### Monitor CPU and memory

With metrics enabled, a manager reports current resident memory on
supported hosts. CPU accounting is opt-in. The [request controller](../examples/requests/src/main.blood)
and the [test host’s manager](../cmd/controller-lab/src/main.blood)
enable both. Each series has one sample without labels, covering every
controller, client and server task in the process.

| Prometheus series | Interpretation |
| --- | --- |
| `process_cpu_seconds_total` | Cumulative user and system CPU seconds. Use `rate(process_cpu_seconds_total[5m])` for the average number of CPU cores consumed. |
| `process_resident_memory_bytes` | Resident memory at scrape time. Divide by `1024 * 1024` to display MiB. |

To enable CPU collection, run a [ProcessCPUCollector](../pkg/metrics/process_metrics.blood)
in a task owned by your application. For the live standard library sampler,
add `ffi: Ffi {}` to the application’s [package manifest](../examples/requests/package.blood)
and provide `std.os.Libc` alongside the usual services in `main`.
No custom C symbols or subprocesses are involved. The runtime package
keeps its existing permissions.

```blood
let collector = controller_runtime.ProcessCPUCollector.new()
defer controller_runtime.ProcessCPUCollector.close(move collector)
let source = collector.source()
manager.process_cpu = .Some(source)
scope {
    let cpu = fork { provide { std.sys.HostTelemetry.Live } { source.serve() } }
    defer std.tasks.Task.cancel(move cpu)
    controller_runtime.Manager.serve_requests(move manager, "0")?
}
```

Configure `manager.metrics_address` before this block. Only authorized
metrics scrapes request a sample. A busy or closed channel, or no reply
within 100 ms, omits the CPU reading for that scrape. Other series
remain available.

The resident gauge can fall between scrapes and can miss a short spike.
The [benchmark harness](../BENCHMARKS.md) records peak resident memory
for a whole run. The [live comparison](../test/integration/envtest_metrics_test.go)
checks the series against an upstream manager as a controller handles
creation, requeue and deletion.

### Export application metrics

Register a [MetricFamily](../pkg/metrics/application_metrics.blood) before
starting the manager. The family shares the existing `/metrics` listener
and its access controls. Pass a borrowed family to the function that
registers it and to the workers that update it. Keep the owner alive until
the manager and its workers have returned.

```blood
let seconds = controller_runtime.MetricFamily.histogram(
    "worker_duration_seconds", "Work duration.", ["queue"], [0.1, 0.5, 1.0])?
defer controller_runtime.MetricFamily.release(move seconds)
serve_workers(seconds)?
```

In `serve_workers`, call `manager.add_metric(seconds)?`. In the worker,
call `seconds.observe(["live"], 0.2)?`. See the [complete two-worker example](../test/bloodclient/src/application_metrics.blood)
and [Prometheus comparison](../test/integration/application_metrics_test.go).

| Constructor | Updates |
| --- | --- |
| `MetricFamily.counter(name, help, labels)` | `add(values, amount)` accepts nonnegative increments |
| `MetricFamily.gauge(name, help, labels)` | `set(values, value)` and signed `add(values, amount)` |
| `MetricFamily.histogram(name, help, labels, bounds)` | `observe(values, value)` updates cumulative buckets, count and sum |

Supply label values in declaration order. A family without labels starts
at zero. A labelled series appears on its first update. Use
`family.remove(values)?` to retire a series. A scrape snapshots each
family independently and releases its lock before formatting the response.

Each manager accepts up to 16 families, each with up to 64 active series
and eight labels. Choose stable values such as queue names. Avoid object
names, credentials and error text. Values must be finite. Histograms
accept 1 to 32 strictly increasing finite bounds and supply `+Inf`.

Metric and label names use ASCII letters, digits and underscores, up to 96
bytes. A digit or `__` cannot start a name. The histogram label `le` and
the prefixes `controller_runtime_`, `mirror_`, `workqueue_`, `leader_election_`,
`rest_client_`, `client_go_`, `certwatcher_`, `process_`, `go_` and `promhttp_` are reserved.
Help text must contain 1 to 512 bytes. Each label value is limited to 256
bytes and the combined escaped label pairs to 512 bytes.

### Add a diagnostic endpoint

Add `--metrics-info-path=/debug/info` to an enabled metrics listener to
serve `{"runtime":"controller","status":"ok"}`. Repeat it for multiple
paths. Only the metrics listener serves these routes. They inherit its
TLS, client certificate and delegated authorization settings.

For a custom [handler](../pkg/metrics/metrics_handlers.blood), implement
`Managed.metrics_handler` and call
`manager.add_metrics_handler("/debug/task", "work")?` after registering
the controller named `work`. The callback sees the method, registered
path, a `verbose` flag and the current probe status. It receives no
request headers or raw query. Return up to 64 KiB of plain text or one
JSON object and a status of 200, 400, 404, 500 or 503. See the [complete
callback](../pkg/metrics/metrics_handlers_test.blood).

Register up to 32 GET routes. Use distinct literal paths with no segment
overlap with each other, `/metrics`, the default probe paths or custom
probe paths. The [shared tests](../test/conformance/metrics_extra_test.go) cover
routing, validation and listener isolation.

### Protect the metrics listener

Set `--metrics-tls-cert-file` and `--metrics-tls-key-file` together on
a dedicated loopback address. Probes continue to serve plain HTTP on
a separate port. Use `--metrics-client-ca-file` to require client
certificates signed by the specified CA. Without a verifier, HTTPS
alone allows any caller that can reach the listener to scrape it.

```sh
.build/greeting 8001 dev --watch --health-probe-bind-address=127.0.0.1:8081 \
  --metrics-bind-address=127.0.0.1:8443 \
  --metrics-tls-cert-file=server.crt --metrics-tls-key-file=server.key \
  --metrics-client-ca-file=scrapers.crt --metrics-tls-reload-ms=30000
```

Blood exposes `manager.metrics_tls` with `cert_file`, `key_file`,
`client_ca_file` and `reload_ms`. Go exposes `Manager.MetricsTLS`.
The [listener](../pkg/metrics/metrics_tls.blood) uses TLS 1.3. The client
CA stays pinned at startup. Set a reload interval of 1–86,400,000 ms
to recheck the serving pair on new connections. The default loads once.
A missing or mismatched replacement leaves the last working pair active.
The [live comparison](../test/integration/envtest_metrics_tls_test.go) rotates
a projected Secret and checks rejected callers, the new certificate,
controller progress and Prometheus metrics.

### Watch serving certificate reloads

Use the manager’s metrics endpoint to check whether the serving pair can
still be read from its mounted files.

| Counter | When it increases |
| --- | --- |
| `certwatcher_read_certificate_total` | Each attempted load for a reload-enabled listener, including the initial pair |
| `certwatcher_read_certificate_errors_total` | A read, parse or validation failure during that load |

The two counters combine the manager’s HTTPS metrics and webhook
listeners. They have no labels. An invalid replacement increments both
counters and leaves the previous certificate in use. With no reload-enabled
listeners both counters stay at zero. A failed client TLS
handshake alone is not a serving certificate read error.

The manager checks files on the next handshake after the interval.
An idle listener may show no new reads until a client connects. For
background polling, use an [application-owned certificate watcher](webhooks.md#watch-a-serving-certificate).
Its reads are independent of these manager counters.

The [live test](../test/integration/envtest_metrics_tls_test.go)
checks that a mismatched key raises both counters and a corrected
replacement reaches the next authenticated scrape.

### Filter metrics requests

Use `Manager.add_metrics_filter` to apply the same check to `/metrics` and
every registered diagnostic handler. Configure a dedicated HTTPS metrics
listener. Each check receives the method, literal path without the query,
the `verbose` flag and the caller's bearer token. A token is sensitive.
Keep it out of logs, response bodies and metric labels.

For example, reject requests to one diagnostic endpoint even if the
scraper has broad RBAC permission.

```blood
fn restrict_scrapes(request: controller_runtime.MetricsAccess)
    -> controller_runtime.MetricsDecision {
    if request.path == "/debug/private" { return .Forbidden }
    .Proceed
}
```

Return `.Some(restrict_scrapes)` from the registered controller's
`Managed.metrics_filter` resolver for the name `"restricted"`. On a
manager with controller `"work"`, register the named check as follows.

```blood
manager.add_metrics_filter("restricted", "work")?
manager.metrics_auth_filter = true
```

The controller selects the function. The check applies to all routes on
the manager’s metrics listener. Register at most 16 checks in execution
order. Use DNS labels for names and a unique controller and name pair.
An unknown controller or unresolved check fails registration.

With a filter installed, each request to a protected route needs one
well-formed Bearer credential even if the listener requires a client
certificate. Missing, malformed and duplicate credentials get a 401
before application code runs. The borrowed token can be up to 8,192
bytes. Keep checks short and use only the request data you need.

The first rejection ends the request. `Unauthorized` returns HTTP 401,
`Forbidden` returns 403 and `Failure` returns 500. The server never runs
the protected handler or sends a locally rejected token to Kubernetes.

`Proceed` moves to the next check. With delegated review enabled, a
request that passes every application check still needs both Kubernetes
reviews. Without delegation, the application is responsible for
authentication and authorization. A well-formed token alone does not
establish an identity.

The [test application](../test/bloodclient/src/metrics_policy.blood)
shows how to register two filters. Its test tokens only drive the
fixture. The [local API comparison](../test/integration/envtest_metrics_policy_test.go)
checks both modes against [Go's metrics server](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/metrics/server).
It verifies that the application can deny a path allowed by RBAC, that
a denied account cannot get through delegated review and that the
controller can still read its own ConfigMap.

### Delegate scrape permissions to Kubernetes

Set `--metrics-auth-filter` with the metrics TLS options and an
authenticated HTTPS connection to the API server. The first registration
supplies the API credentials. In Blood set `manager.metrics_auth_filter = true`.
The Go field is `Manager.MetricsAuthFilter`. If a metrics client CA is
also configured, a caller needs both its client certificate and bearer
token.

- The manager service account needs cluster-wide `create` permissions
  for `tokenreviews.authentication.k8s.io` and
  `subjectaccessreviews.authorization.k8s.io`.
- Grant each authorized scraper `get` on the non-resource URL `/metrics`.
  A scrape first authenticates its bearer token through a TokenReview.
  A SubjectAccessReview checks the resulting user's access to `/metrics`.
  Each [diagnostic endpoint](#add-a-diagnostic-endpoint) requires a
  separate grant for its own path, excluding the query string.
- Missing credentials and unauthenticated callers receive HTTP 401.
  A denied review returns 403. A failed, malformed or timed-out review
  returns 500 without exposing the API response. The two reviews share a
  three-second budget. A rejected request receives no metrics.

The [native filter](../pkg/metrics/metrics_auth.blood) checks each scrape.
The [live comparison](../test/integration/envtest_metrics_filter_test.go)
uses separate operator and scraper accounts. It checks that an account
allowed to read `/debug/info` cannot read `/metrics` or `/debug/private`,
then revokes a scraper role binding.
The next local scrape reflects the revocation after RBAC propagation.
Upstream's default filter caches the previous allow decision.

### Kubernetes REST calls

With metrics enabled, `rest_client_requests_total` counts each HTTP
attempt by `code`, `host` and `method`. The host is the API authority.
The labels exclude paths, credentials, query strings and TLS name overrides.
An active watch counts as a GET when the response headers arrive. A watch
error in the stream does not rewrite the HTTP status. A transport failure
before headers has code `<error>`.

These counters belong to the manager. They cover discovery, list/watch,
worker requests, Event writes and built-in election clients, including
retries. Independently constructed clients, application-owned lock transports
and the metrics endpoint's own authorization checks are outside that scope.
The [live comparison](../test/integration/envtest_rest_metrics_test.go) checks each
scrape against the requests at an HTTPS gateway, including a real revision
conflict, child creation and deletion.

To measure latency and payload sizes, select one or more histograms with
`--rest-metrics=duration,request-size,response-size,dns` and enable the metrics
listener. In Blood, set `manager.rest_metrics` to a `RESTMetricOptions`
with the desired `duration`, `request_size`, `response_size`, `dns` and
`rate_limiter` fields set to `true`. In Go, set `Manager.RESTMetrics`
with `Duration`, `RequestSize`, `ResponseSize`, `DNS` and `RateLimiter`.
Each defaults to off.

| Option | Prometheus histogram |
| --- | --- |
| `duration` | `rest_client_request_duration_seconds` |
| `request-size` | `rest_client_request_size_bytes` |
| `response-size` | `rest_client_response_size_bytes` |
| `rate-limiter` | `rest_client_rate_limiter_duration_seconds` |
| `dns` | `rest_client_dns_resolution_duration_seconds` |

The [DNS histogram](../test/conformance/rest_dns_test.go) uses the resolved
host name as its only label, without a port. It counts local lookups,
including failed resolutions. IP literals do not trigger DNS samples.
With a tunnel the local resolver sees the proxy name. Blood resolves
when preparing an endpoint and reuses the result. Go observes lookups
on dial. Counts can differ even with the same API requests.

With [API throttling](client.md#limit-api-traffic) enabled, `rate-limiter` records
a sample at the end of each token wait, including immediate grants and
interrupted waits. A cancelled wait can therefore appear in the histogram
without an HTTP attempt. See the [shared cases](../test/conformance/api_rate_metrics_test.go).

The other histograms use `host` and uppercase HTTP `verb`. Empty request
bodies count as zero bytes. For an ordinary read with retries, request
size is sampled per attempt. Duration covers the whole call, including
waits. Response size measures the final decoded reply. Watches, streaming
lists and log streams have no ordinary duration or size samples.
The [live comparison](../test/integration/envtest_rest_histogram_test.go)
checks counts, size sums and cumulative buckets against the API traffic.

Enable `--rest-metrics=retries` or the `retries` field in Blood
(`Retries` in Go) for `rest_client_request_retries_total`, labeled by
`code`, `verb` and `host`. It counts the result of each extra attempt.
For example, a 429 followed by 503 and then 200 contributes one retry
each to the 503 and 200 series. A cancelled wait before sending contributes
no retry. The [live comparison](../test/integration/envtest_rest_retry_test.go)
checks backpressure on both a watch and a child read.

### Election and controller metrics

When election is enabled, `leader_election_master_status{name="<lock ID>"}`
is zero in standby and one while holding the Lease. The label is the
Lease name alone. The series is absent without election.
The [warmup comparison](../test/integration/envtest_warmup_test.go) checks the
gauge on both sides of a takeover.

The same endpoint exposes [controller-runtime metrics](../pkg/metrics/metrics_reconcile.blood).
Use these names in dashboards that expect the upstream label schema.

| Family | What a sample represents |
| --- | --- |
| `controller_runtime_reconcile_total` | Completed attempts split by `result` into `success`, `requeue_after`, `requeue` and `error` |
| `controller_runtime_reconcile_errors_total` | All attempts that returned an error, including terminal errors |
| `controller_runtime_reconcile_timeouts_total` | Attempts for which the controller's own deadline fired, including a handled cancellation |
| `controller_runtime_terminal_reconcile_errors_total` | Explicit terminal errors. Exhausting a retry budget alone does not count. |
| `controller_runtime_active_workers` | Current number of workers reconciling keys |
| `controller_runtime_max_concurrent_reconciles` | Configured worker count |
| `controller_runtime_reconcile_time_seconds` | Classic histogram with 40 finite upper bounds from 5 ms to 60 s, `+Inf`, count and sum |

The broader `mirror_reconcile_total{result="success"}` includes both
kinds of successful requeue. Each scrape takes one consistent snapshot
per controller for these results and the duration histogram. The
[real API comparison](../test/integration/envtest_metrics_test.go) checks the
families, labels, counters, worker settings and bucket boundaries
against the installed upstream manager. Timing values vary per attempt.

For example, this PromQL query computes the 95th percentile in seconds
for each controller over a five-minute window.

```promql
histogram_quantile(0.95,
  sum by (controller, le) (rate(controller_runtime_reconcile_time_seconds_bucket[5m])))
```

The default dispatcher exports the queue series below. Concurrent
drivers keep [controller metrics](../test/conformance/concurrent_priority_test.go)
and can [opt in to queue measurements](#measure-concurrent-queues).

The [workqueue metrics](../pkg/metrics/metrics_queue.blood) use both
`controller` and `name` for the registration. `workqueue_depth` also has a
`priority` label. A priority appears when work first becomes ready at that
level. Each controller keeps the first 25 distinct levels and combines
the rest as `exceeded_cardinality_limit`.

| Family | What a sample represents |
| --- | --- |
| `workqueue_depth` | Ready keys at that priority, excluding running work and pending timers |
| `workqueue_adds_total` | Entries into the ready queue after coalescing |
| `workqueue_retries_total` | Positive delays scheduled, including successful polls and explicit requeues |
| `workqueue_unfinished_work_seconds` | Total elapsed time for current attempts |
| `workqueue_longest_running_processor_seconds` | Age of the oldest current attempt |
| `workqueue_queue_duration_seconds` | Time from ready admission to dispatch |
| `workqueue_work_duration_seconds` | Time from dispatch to completion |

The two duration histograms each have 12 finite bounds from 10 ns through
1,000 seconds and a `+Inf` bucket. The local hosts compute current worker
ages at scrape time. Upstream updates those gauges periodically.
[Live tests](../test/integration/envtest_queue_metrics_test.go) compare all seven
families, queue order and the effects of a delayed requeue.

### Measure concurrent queues

Enable the metrics listener and pass `--concurrent-queue-metrics` along
with a built-in concurrent queue. For example, add these flags to the
watched requests example.

```sh
--concurrent-queue=requests --metrics-bind-address=127.0.0.1:8080 --concurrent-queue-metrics
```

In Blood set `manager.concurrent_queue_metrics = true`. The manager
measures its built-in FIFO and priority drivers. Custom drivers remain
responsible for their own instrumentation. Without this option,
concurrent registrations expose only the controller series by default.

All seven queue families use the registration name. A typed stage gets
its own row, such as `assignments/typed`, separate from the
`assignments` projection. The bare flag reports depth in a single
`priority=""` series, matching the public client-go metrics provider.

To see separate priority classes, run a concurrent priority queue and
select `--concurrent-queue-metrics=priority`. For example, on a local fixture
run this command.

```sh
.build/requests 8001 v1 ConfigMap dev --watch \
  --concurrent-priority-queue=requests --concurrent-queue-metrics=priority \
  --metrics-bind-address=127.0.0.1:8080
```

In the Blood SDK set `manager.concurrent_priority_metrics = true` with
a metrics listener and a built-in priority queue. This enables the queue
families and selects per-priority depth in one step. The setting is local
to that manager. Leave it off and use `manager.concurrent_queue_metrics`
alone for aggregate depth.

A manager configured this way needs a priority queue on a primary
controller or a concurrent typed stage. The typed stage supplies its
driver when it starts. A typed FIFO then reports aggregate depth, while
a custom driver that never attaches a meter exports no queue series.

An initial object normally starts at `priority="-100"` and a live event
at `priority="0"`. A promotion moves one item between those gauges.
It adds no second arrival and preserves the original wait time.
Previously observed labels remain visible at zero after a drain.
FIFO drivers in the same manager retain aggregate depth.

Blood keeps 25 distinct priority labels and groups additional priorities
under `exceeded_cardinality_limit`. It remembers where each item was
counted, so draining an earlier class cannot drive the overflow gauge
negative. The pinned upstream provider switches all subsequent operations
to the overflow label after that limit, including decrements for earlier
classes. Compare individual classes within the supported range.

Adding an active key reserves one follow-up. The first such offer
increases depth immediately, even when a worker still holds the key.
Duplicates leave the count and original wait time intact. Delayed offers
count as retries when requested and enter ready depth when due, even if
every worker is busy. A FIFO queue also counts an explicit `AddAfter(0)`
as a retry. A priority queue counts only positive delays.
[Shared cases](../test/conformance/concurrent_queue_metrics_test.go)
check blocked workers, typed stages, coalescing and timer delivery.
The Go comparison host uses the upstream process-wide registry only
when explicitly testing priority labels. Each such scenario runs in a
fresh process. The host samples the projection before the driver and
checks that the ready counts agree with the arrival and dequeue totals.
Blood tracks depth inside each manager. Managers can reuse controller
names without inheriting metrics from a previous run.

The [priority cases](../test/conformance/concurrent_priority_metrics_test.go)
exercise promotions and shutdown. The [live comparison](../test/integration/envtest_queue_metrics_test.go)
checks the initial and live gauges against the upstream manager.

### Webhook measurements

Cohosted webhooks can expose three additional metric families on the
manager's metrics listener. Set `WebhookServer.metric_paths` in Blood
or `MetricPaths` in Go to the routes the handler serves. The Greeting
example registers `/mutate-greetings`, `/validate-greetings` and
`/convert-greetings`. Use up to 32 unique absolute paths of at most
256 bytes each. Only plain path segments with ASCII letters, digits,
`-`, `.`, `_` and `~` are accepted. Empty segments and the special
segments `.` and `..` are invalid. The default list is empty.

| Family | What a sample represents |
| --- | --- |
| `controller_runtime_webhook_requests_total` | Completed requests by `webhook` path and HTTP `code`. The 200 and 500 series start at zero. |
| `controller_runtime_webhook_requests_in_flight` | Active handlers by `webhook` path, including time spent reading a request body |
| `controller_runtime_webhook_latency_seconds` | Duration by `webhook` path, using the workqueue histogram bounds from the first observation |

Query strings and arbitrary URLs never become labels. A denied
AdmissionReview still counts as HTTP 200 if the handler answered
successfully. The [live comparison](../test/integration/envtest_webhook_mtls_test.go)
checks this against upstream by admitting one dry run and rejecting another
through the API server. Standalone webhook mode has no metrics listener.

With `--record-events`, each successful annotation repair queues a `Normal` Event
with reason `Reconciled` and action `Patch`. The reference identifies the
object and its pre-patch resourceVersion. The note contains no object
data. Grant `create` on `events` in the `events.k8s.io` API group in
each object's namespace. For cluster-scoped objects, Events go to the
`default` namespace.

Custom operators decide when to call `api.record_event`. The Greeting
example emits a notification when it changes status. Avoid including
resource contents or credentials in an Event note.

Add `--event-series-ms=60000` to combine matching occurrences up to one
minute apart. The option requires `--record-events` and accepts 1 through
86,400,000 milliseconds. Grant `patch` as well as `create` on Events.
The [series test](../test/integration/envtest_event_series_test.go) uses a service
account without permission to read Events.

The first occurrence creates an Event. A repeat patches its `series.count`
and `lastObservedTime` with the last acknowledged resourceVersion. A change
in object UID, reporter, type, reason, action or note starts a new series.
Each controller tracks its 256 most recently used series in memory. An
expired or evicted entry, process restart or failed update causes the next
occurrence to start a new Event. Each repeat makes an API call by default.

For frequent repeats, add `--event-batch-ms=1000`. Choose a value from 1
through the configured series interval. The sender writes occurrences one
and two immediately. On the third it starts a fixed window. At the deadline
it patches the cumulative count and latest observation time together.
Further arrivals never postpone a pending deadline. Each sender keeps at
most 64 pending batches and flushes the oldest early under pressure.
`mirror_events_total` counts successful or failed HTTP writes, so one
successful batch adds one to `sent`. The [live test](../test/integration/envtest_event_series_test.go)
checks that six occurrences produce one POST and two PATCH requests.

Each controller has one background sender and space for 64 waiting Events.
A full queue drops the next Event. Failed sends are counted once and do
not cause another repair. In a one-shot run, each controller gets up to
one second to finish sending after its own queue drains. Cancellation can
discard outstanding Events. Treat these notifications as best effort.

In code, set `metrics_address`, `record_events`, `event_series_ms` and
`event_batch_ms` on the Blood manager, or `MetricsBindAddress`,
`RecordEvents`, `EventSeriesMS` and `EventBatchMS` on the Go manager. The
[integration tests](../test/integration/observability_test.go) cover blocked
senders, lost Events and a scrape with all 64 controllers registered.
