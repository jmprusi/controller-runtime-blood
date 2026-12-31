# Admission, authentication and conversion webhooks

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Watch a serving certificate](#watch-a-serving-certificate)
- [Read admission context and customize the HTTP server](#read-admission-context-and-customize-the-http-server)
- [Review bearer tokens](#review-bearer-tokens)
- [Return a custom HTTP response](#return-a-custom-http-response)
- [Set a manager shutdown deadline](#set-a-manager-shutdown-deadline)
- [Run a shutdown hook](#run-a-shutdown-hook)
- [Finish pending admissions during shutdown](#finish-pending-admissions-during-shutdown)
- [Serve admission through a Kubernetes Service](#serve-admission-through-a-kubernetes-service)
- [Authenticate webhook callers](#authenticate-webhook-callers)

The [server](../pkg/webhook/webhook_server.blood) accepts a `Webhooks` layer.
The [sample layer](../examples/greeting/src/webhook.blood) handles
`admission.k8s.io/v1` and `apiextensions.k8s.io/v1`. Use a disposable
server certificate for the loopback address and its matching key.

```sh
.build/greeting webhook 127.0.0.1:9443 --tls-cert-file=server.crt --tls-key-file=server.key
```

The same `webhook` subcommand exists in `.build/controller-lab` and
`.build/reference`. The TLS 1.3 listener defaults to loopback. It exposes
`GET /healthz` and accepts JSON review POSTs up to 3 MiB.

| POST path | Example behavior |
| --- | --- |
| `/mutate-greetings` | Defaults a missing `spec.message` to `Hello` using a JSON patch and returns a warning |
| `/validate-greetings` | Rejects blank messages and messages longer than 80 Unicode characters |
| `/audit-greetings` | Applies the same message policy, returns a 403 denial on failure, warns on dry runs and records audit annotations |
| `/convert-greetings` | Converts v1alpha1 `spec.greeting` and v1beta1 `spec.text` through v1 `spec.message`, preserving object identity |

To serve reviews in the controller process, pass the HTTPS settings to a
watched operator or a watched `manager`. All three flags are required together.

```sh
.build/greeting 8001 dev --watch --webhook-bind-address=127.0.0.1:9443 \
  --tls-cert-file=server.crt --tls-key-file=server.key
```

The [manager](../pkg/manager/manager_webhook.blood) loads the certificate and
binds the socket before discovery. Reviews remain available on a standby
and while caches are syncing. A signal, listener failure or fatal controller
error shuts down the whole group, including half-open TLS connections.

To use a projected Secret, add `--tls-reload-ms=30000` or set
`WebhookServer.reload_ms`. After the interval, the next TLS handshake
reopens both paths and tries the new certificate and key. A missing,
malformed or mismatched pair leaves the last working pair in service.
The server tries again after another interval. Existing sessions keep
their identity. Both paths must point to regular files of at most 4 MiB.
The default loads once at startup. Omit the option for that behavior or
use 1–86,400,000 milliseconds. The [rotation test](../test/integration/envtest_rotation_test.go)
switches Secret-style symlinks under live admission traffic.

For an object operator, provide `Operator` and `Webhooks` around
`Manager.serve_operators_with_webhooks(move manager, probe_address, server)?`.
The server is a `WebhookServer { address, cert_file, key_file }`. Use
`Manager.serve_application` with `Operator`, `Requests`, `HealthChecks` and
`Webhooks` for a mixed application with custom checks. The corresponding
`manager.run_application(probe_address, server)?` accepts cancellation
from the calling task without installing signal handlers.

The [API-server test](../test/integration/envtest_webhook_test.go) installs the
three CRD versions and both admission configurations on an isolated
control plane. It checks dry-run defaulting, validation, persistence and
a beta LIST after a write through alpha.

## Watch a serving certificate

Use an application-owned [`CertificateWatcher`](../pkg/certwatcher/watcher.blood)
to observe renewals while the listener is idle. Construction loads
and validates the first pair. Read a detached public certificate before
and after a manual refresh.

```blood
let owner = controller_runtime.CertificateWatcher.new("tls.crt", "tls.key")?
defer controller_runtime.CertificateWatcher.close(move owner)
let initial = owner.current()
let changed = owner.refresh()?
let active = owner.current()
let (reads, failures) = owner.read_counts()
```

`ServingCertificate` contains the leaf DER, its SHA-256 fingerprint
and a revision starting at one. A refresh compares the first
certificate's DER bytes and a digest of the key file's exact PEM bytes.
It returns `true` when it publishes a replacement. Rewrapping
the certificate or changing only the rest of the chain leaves the
current identity in place. Changing the key file's whitespace counts
as a change if the resulting pair still parses.

If the Secret changes one file at a time, a mismatched pair fails the
refresh. Existing and new handshakes can still use the last valid
identity. A later successful refresh makes the replacement available to
new handshakes. Stopping the poller leaves the current pair available.

Call `owner.start(10000)?` in a cancellable task to poll every ten
seconds. Set the interval to 1–86,400,000 milliseconds. This checks both
paths each interval, including after an atomic rename. There is one
poller per owner. A manual refresh during an active read returns
`CertificateBusy`. Capture the owner's `read_counts()` separately from
the manager's [listener counters](observability.md#watch-serving-certificate-reloads).

For notifications, [`with_callback`](../pkg/certwatcher/watcher_callback.blood)
delivers the current public identity before starting the application
callback. It lends the application a `ServingCertificates` handle.
Use this handle for reads, refreshes and polling inside the callback.
Notifications run in order, outside the identity lock. Use a concurrent
task scheduler. An inline-only scheduler cannot start the callback
receiver and registration fails. One additional change can queue while
the observer runs. A further refresh waits for room. Keep the observer
short and avoid waiting for a future change in the callback.

To use the cached identity with a [standalone webhook](../pkg/certwatcher/watcher_webhook.blood),
pass the handle to `server.run_with_watcher(handle)?`. For manual
refresh without callbacks use `owner.borrow()`. Choose a loopback address,
matching certificate and key paths and no independent reload interval,
drain deadline or Service identity. An optional client CA stays pinned.
Join all users before closing the owner.

Run `make test-certwatcher` to compare the
[upstream watcher](../test/reference/serving_watcher_test.go) and
[Blood adapter](../test/bloodclient/src/serving_watcher.blood).
Each step checks the active leaf on a new loopback TLS connection.
The manager's `reload_ms` setting still uses demand-driven refresh.

## Read admission context and customize the HTTP server

Use `WebhookHTTP.review(request, body)` when the policy needs HTTP context.
A [WebhookRequest](../pkg/webhook/webhook_http.blood) exposes the method, host,
path, raw query and optional route name. `header` and `header_values`
use case-insensitive lookup for Accept, Audit-ID, Content-Type, User-Agent,
Traceparent, X-Request-ID and X-Correlation-ID. Treat these values as
untrusted. Use the admission review's `user_info` for the requesting
Kubernetes identity. Authentication and cookie headers stay private.

[AdmissionRequest](../pkg/webhook/admission/webhook_review.blood) includes the operation,
UID, namespace, name, kind, resource, subresource, original request types
when converted, dry-run value and presence, and the user's UID, username,
groups and extra fields. The object, old object and operation options
remain available as JSON. Use `AdmissionDecision.allow`, `deny`, `errored`
or `patched`, then call `warn` or `annotate` before `req.respond(decision)?`.

The [audit example](../examples/greeting/src/webhook.blood) records categories
such as operation, caller class, conversion and subresource, without
copying usernames or object data into annotations. The [live test](../test/integration/envtest_admission_context_test.go)
checks the API server's warning headers and metadata-level audit log on
a dry run, a denied write, a status change and a delete. The test server
assigns an audit ID to its own event and omits that header on admission.

Use `WebhookServer.serve_requests` or the manager's
`serve_operators_with_webhook_requests` for a custom layer. Existing
`Webhooks` implementations still receive the path and body. To register
additional endpoints, configure the [mux](../pkg/webhook/webhook_mux.blood)
before serving. Register each review route you want to keep as well.

```blood
let state = controller_runtime.WebhookStarted.new()
cfg.started = .Some(state)
cfg.mux.register("GET", "/app/check", "check")?
cfg.mux.register("POST", "/validate", "validate")?
cfg.mux.register("GET", "/webhook/items/{name}", "item")?
cfg.mux.register("GET", "/webhook/items/current", "current")?
cfg.mux.register("", "/webhook/files/{path...}", "fallback")?
cfg.mux.register("GET", "/webhook/files/{path...}", "get")?
cfg.mux.register("HEAD", "/webhook/files/{name}", "head")?
```

Dispatch on `request.route`. A mux accepts up to 32 method and pattern
pairs. Use an empty method for a fallback. Method names start with an
uppercase ASCII letter and allow uppercase letters, digits and hyphens
up to 32 bytes. CONNECT, TRACE and upgrades are rejected. POST, PUT and
PATCH require JSON. All other methods take no body. A HEAD request uses
the GET route unless a more specific HEAD route exists. The handler sees
HEAD and returns the representation whose length the server sends. The
server suppresses the response body.

The most specific match wins. Registration rejects ambiguous overlaps,
including a narrower method with a broader overlapping path. The path
excludes the query and allows up to eight named captures. A literal wins
over `{name}`, which matches one unescaped segment of unreserved ASCII.
A terminal `{path...}` captures the remaining suffix. For the example
above, `/webhook/files/` captures an empty string and `/webhook/files/a/b`
captures `a/b`. The slash before the suffix is required. The server
rejects escapes, doubled slashes and dot segments without redirecting.
Read `request.path_value("name")` for the captured value and
`request.pattern` for the registration. Use a DNS label for the
handler name. Metrics use the pattern and never a captured value. The borrowed
`state.is_started()` and `state.started_checker()?` track the lifetime
of this TLS listener, independently of controller readiness or leadership.
Go exposes `WebhookServer.Mux.Register` and `WebhookStarted.StartedChecker`.

Add `--webhook-tools` to the example's TLS flags to try
`GET /webhook/started` and `POST /webhook/check-message`. The latter accepts
`{"message":"Hello"}` and returns `{"valid":true}`. See the
[handler and middleware](../examples/greeting/src/webhook_tools.blood) and
[shared tests](../test/conformance/webhook_tools_test.go). The example also serves
[method-specific item routes](../test/conformance/webhook_routes_test.go) under
`/webhook/items/{name}`. The [live mux test](../test/integration/envtest_webhook_tools_test.go)
checks literal precedence, GET and HEAD lengths and each method with valid
and missing client certificates against the upstream server and all three
local executables.

The independent [`--webhook-files` example](../test/conformance/webhook_files_test.go)
shows a method fallback, explicit OPTIONS and PROPFIND routes, and a
single-segment HEAD override. It echoes routing data and never opens a file.

## Match an admission subresource

An update to `apps/v1 deployments/scale` carries `autoscaling/v1 Scale`
objects. Check the decoded kind, the parent resource and the subresource
separately before dispatching to an admission policy.

```blood
let target = controller_runtime.AdmissionTarget {
    kind: controller_runtime.AdmissionKind {
        group: "autoscaling", version: "v1", kind: "Scale",
    },
    resource: controller_runtime.AdmissionResource {
        group: "apps", version: "v1", resource: "deployments",
    },
    sub_resource: "scale",
}
let review = target.decode(body)?
```

An empty `sub_resource` matches the parent endpoint only. Use `review.operation`
to restrict the operation and check which object images are present. The
[example verifier](../test/bloodclient/src/admission_target.blood) requires
an UPDATE and examines both the old and new replica counts. Original request
types are available for converted requests. They do not override the target.

The [local API test](../test/integration/envtest_admission_target_test.go) sends
real Scale updates to the Blood webhook. It checks a dry run, an allowed
write and a rejected write against the parent Deployment.

The simpler `admission_request` helper takes one group and version for both
types, accepts a missing resource and leaves subresource filtering to your
policy. Use `AdmissionTarget` when routing depends on the exact endpoint.

## Review bearer tokens

Use [`token_review`](../pkg/webhook/authentication/token_review.blood) to
answer a [Kubernetes authentication webhook](https://kubernetes.io/docs/reference/access-authn-authz/authentication/#webhook-token-authentication).
The API server sends a TokenReview to a route you choose. This direction
is separate from a metrics listener that asks Kubernetes to authorize a
scrape. The helper supplies the wire protocol. **Your application must
verify credentials and the audience they were issued for.**

Register an explicit POST route before starting the listener.

```blood
cfg.mux.register("POST", "/authenticate", "authenticate")?
```

Inside the matching `WebhookHTTP.review` branch, pass the content type
and body to the helper. This example denies every request. It exercises
the response path without installing a test identity.

```blood
return controller_runtime.token_review(request.header("Content-Type"), body) { req =>
    controller_runtime.TokenReviewDecision.Unauthenticated
}
```

The callback receives `TokenReviewRequest` with the version, UID, token
and requested audiences. It can use captured state to decide locally.
Never log the body or token. Use [client certificate authentication](#authenticate-webhook-callers)
to restrict who can submit reviews.

| Decision | Response |
| --- | --- |
| `.Authenticated { user, audiences }` | A verified `AuthenticationUserInfo` with a username, optional UID, groups and extra values |
| `.Unauthenticated` | Deny without an authenticator error |
| `.Unrecognized` | Deny with the fixed error `not recognized` |
| `.Errored` | Report `backend unavailable` without backend details |

If the request includes audiences, return the intersection with the
credential's verified audiences. Deny when the intersection is empty.
If the request has no audiences, verify the token for the Kubernetes API
server and return an empty list. Blood rejects mismatched audiences and
an invalid identity.

Blood limits the combined identity and audience values to 64 KiB and
individual fields to 2,048 bytes. Use at most 256 groups, 64 audiences,
64 extra keys and 64 values per extra key. A malformed request gets a
generic error without the submitted token. The [native tests](../pkg/webhook/authentication/token_review_test.blood)
check these limits, invalid audience selections and reflected credentials.

Use `application/json` and a body smaller than 1 MiB. A valid review
returns its UID and the same `authentication.k8s.io/v1` or `v1beta1`
version. HTTP 200 carries the decision, including errors. Read
`status.authenticated` to determine success. The [offline comparison](../test/integration/authentication_token_review_test.go)
uses the [upstream handler](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/webhook/authentication)
with synthetic requests. It covers the review exchange independently of
the HTTPS listener.

## Return a custom HTTP response

A mux handler returns a `WebhookResponse`. JSON is the default media
type. To signal temporary backpressure with UTF-8 text, return a bounded
retry interval in seconds.

```blood
controller_runtime.WebhookResponse {
    code: 429, media: .Text, body: "busy\n",
    headers: [controller_runtime.WebhookField { key: "Retry-After", value: "3" }],
}
```

The server accepts 200, 201, 202, 204 and 400–599. A 204 response needs an
empty body and has no media type or content length. HEAD reports the byte
length of the corresponding body and sends no body. A custom status, text
media or application headers limit the response body to 3 MiB. A plain 200
JSON review keeps its existing behavior.

Use up to 16 distinct fields with a combined limit of 4,096 bytes including
separators. Names are case-insensitive, up to 64 bytes. Values must be
nonempty printable ASCII up to 512 bytes, without surrounding spaces.
Supported fields include `Cache-Control`, `ETag`, `Retry-After` (0–86400
seconds), `X-Result`, `X-Worker`, `X-Request-ID`, `X-Correlation-ID` and
`X-App-*`. The transport controls framing. Invalid output produces an empty
500 response and discards all application headers before writing anything.

Add `--webhook-responses` to the Greeting example's TLS flags and try
`GET /webhook/responses/text`, `HEAD /webhook/responses/accepted` or
`GET /webhook/responses/busy`. See the [example](../examples/greeting/src/webhook_responses.blood),
[validation rules](../pkg/webhook/webhook_response.blood) and
[mutual TLS comparison](../test/integration/envtest_webhook_responses_test.go).

## Set a manager shutdown deadline

Use `--graceful-shutdown-timeout-ms=4000` with `--watch` to give
controllers, runnables and pending webhook requests one shared four-second
budget after SIGTERM, SIGINT or `ManagerHandle.stop()`. It also works
without webhooks. Set `manager.graceful_shutdown_timeout_ms` in Blood
or `Manager.GracefulShutdownTimeout` in Go. The flag accepts 1–300,000 ms.
Omitting both timeout flags preserves immediate cancellation.

At stop, readiness falls and the manager stops admitting new reviews.
With a shared deadline, all-replica work stops first. It joins before
leader-only tasks and their controllers stop. Shared cache watches stay
open through both groups. A private cache stops with its controller.
Admitted webhook requests can finish after shared caches close.
Health checks, metrics and renewal of an acquired Lease continue while
work finishes. A clean stop can release the Lease after tasks join.
If the deadline expires, the manager cancels pending I/O, reports
`graceful shutdown timeout` and by default leaves the Lease to expire. A callback
must still return when cancelled. The runtime cannot safely interrupt
arbitrary application code. The optional final Lease release has its own
short network timeout.

The [shared tests](../test/conformance/graceful_shutdown_timeout_test.go)
cover all five controller commands, application and signal stops, pending
discovery, lost leadership and competing deadlines. The
[live comparison](../test/integration/envtest_webhook_drain_test.go) checks the
normal and expired paths with two simultaneous mTLS admissions and a
real Kubernetes Lease.

**Choose how a successor takes over.** With only
`--leader-election-release-on-cancel`, the manager releases on a clean
stop. After a timeout the next replica may wait for the remaining Lease
duration. To also request release on timeout, set both flags.

```sh
--leader-election-release-on-cancel --leader-election-release-on-timeout
```

This matches the handoff observed with upstream `LeaderElectionReleaseOnCancel`
when both reviews are still pending at the deadline. The operator still
exits with an error. It attempts release only after cancelled tasks join.
A fresh ownership check and a conditional update clear the holder and set
the duration to one second. A lost Lease, expired renewal budget or
failed update can leave the next replica waiting for normal expiry.
See [Lease handoff](lifecycle.md#release-after-a-timeout) for the SDK options.

## Run a shutdown hook

With the manager deadline enabled, register a callback in the appropriate
group with `manager.add_shutdown_hook("flush", false)?`. Implement
`Runnables` as for a normal manager task. The hook receives a fresh client
and the time left in the common shutdown budget. Pass `true` for work that
runs only on an elected replica, or on every replica when election is off.
Register hooks before starting the manager. Hooks share the 32 runnable
slots and their names must be unique.

The manager CLI can exercise each phase with one live object read. Add
`--monitor-on-stop=flush,all,v1,ConfigMap,dev,flushed` or
`--monitor-on-stop=commit,leader,v1,ConfigMap,dev,committed` to a watched
manager with an overall deadline. An unsuccessful read fails shutdown.
Lost leadership and forced cancellation can interrupt a hook. Use hooks
for bounded cleanup that can tolerate interruption.

The [ordering test](../test/integration/envtest_shutdown_order_test.go) pauses
each group's read and checks both watch connections, the active Lease
and two pending webhook requests at each step. Run `make test-shutdown`
for the local API comparison.

## Finish pending admissions during shutdown

On a manager that cohosts webhooks with `--watch`, set
`--webhook-drain-ms=4000` to give in-flight reviews up to four seconds
to finish after SIGTERM, SIGINT or an application stop. The range is
1–60,000 milliseconds. The programmatic fields are `WebhookServer.drain_ms`
in Blood and `WebhookServer.DrainTimeout` in Go. A standalone webhook
has no manager to coordinate this option.

A shorter webhook deadline closes only pending HTTPS connections.
The rest of the manager keeps its remaining time and can exit cleanly.
If the deadlines are equal or the manager deadline is earlier, the
manager reports a timeout when work is still pending. Both timers start
at the same instant.

When shutdown starts, the manager stops controller work, clears readiness
and stops admitting new reviews. A review whose headers have already been
read can still finish uploading the body and receive its decision.
Idle connections do not hold the manager open. Active reviews share one
deadline, also subject to the existing per-request timeout. The timer
bounds network waits. Application callbacks still need to cooperate
with cancellation.

While waiting, the manager keeps health checks, metrics and any active
leader election running. Losing leadership aborts the drain. On a clean
stop, optional lock release follows the last worker and request. The
[live comparison](../test/integration/envtest_webhook_drain_test.go) holds two
authenticated requests open across shutdown, checks an allow and a deny,
and observes a fresh Lease renewal between the two decisions. The
[shared cases](../test/conformance/webhook_drain_test.go) also cover timeouts
and a changed lock holder.

## Serve admission through a Kubernetes Service

The [optional deployment](../examples/greeting/README.md#install-the-admission-service)
uses two separate webhook Pods without service account tokens. Set
`--webhook-service-name=NAME.NAMESPACE.svc` and `--webhook-ca-file=PATH`
together with the certificate, key and listener address. These options work
for a standalone webhook and a cohosted manager. The programmatic fields
on `WebhookServer` are `service_name` and `ca_file` in Blood, `ServiceName`
and `CAFile` in Go. Only this mode accepts a specific IPv4 Pod address
such as `10.0.0.7:9443`. It leaves diagnostics on loopback.

On startup and reload the [server](../pkg/webhook/webhook_service.blood) checks
the key pair, certificate validity, DNS name and chain against the supplied
PEM bundle of one to eight CA certificates. A bad reload keeps the last
verified identity. The listener rejects a different nonempty TLS server
name (SNI) but permits clients that omit SNI. Caller authentication is
optional. Isolate the Service and use only disposable credentials.

## Authenticate webhook callers

For a standalone or cohosted webhook, add `--webhook-client-ca-file=PATH`
or set `WebhookServer.client_ca_file` in Blood or `ClientCAFile` in Go.
This requires a valid TLS 1.3 client certificate even for `/healthz`.
Supply a dedicated PEM bundle containing one to eight distinct CA
certificates, at most 1 MiB. The leaf needs explicit `clientAuth` usage.
The trust roots are pinned at startup. Restart the webhook to change them.
The serving identity can still reload separately with `--tls-reload-ms`.

The [admission example](../examples/greeting/README.md#authenticate-the-api-server)
mounts only the public client CA in the webhook Pods. Configure the
[API server's admission credentials](https://kubernetes.io/docs/reference/access-authn-authz/extensible-admission-controllers/#authenticate-apiservers)
for that specific Service. The [live comparison](../test/integration/envtest_webhook_mtls_test.go)
uses upstream `webhook.Options.ClientCAName`, both hosts and the standalone
Blood operator. It checks valid admission requests and verifies that a
missing or unrelated client certificate cannot reach an HTTP handler.

`make test-webhookcert` runs the [offline Blood issuer](../cmd/webhookcert/src/)
and checks each fresh, 24-hour identity with Go's TLS and X.509 libraries.
The [Service test](../test/integration/envtest_service_test.go) renders the actual
Kustomize templates, including the [Service reference and CA bundle](https://kubernetes.io/docs/reference/access-authn-authz/extensible-admission-controllers/).
A private Unix socket forwards the API server's encrypted connections to
a local process in place of cluster networking. Kubernetes itself verifies
TLS and handles CREATE, UPDATE, dry runs and namespace matching. The test
also runs the standalone operator's full reconciliation and cleanup cycle
with the admission policies active. The [multi-version overlay](../examples/greeting/kustomization.yaml)
adds two older served versions, retaining v1 as the storage version.
The test writes through beta, reads through alpha, checks the v1 controller's
ConfigMap and status, rejects a blank alpha update, then restores the
original CRD and verifies the stored object kept its UID and value.
