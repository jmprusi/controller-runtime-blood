# Generic Kubernetes client

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Prefer protobuf for built-in reads](#prefer-protobuf-for-built-in-reads)
- [Decode a detached Kubernetes document](#decode-a-detached-kubernetes-document)
- [Send protobuf creates and updates](#send-protobuf-creates-and-updates)
- [Scale a workload without writing its parent](#scale-a-workload-without-writing-its-parent)
- [Limit API traffic](#limit-api-traffic)
- [Retry a read or a failed watch handshake](#retry-a-read-or-a-failed-watch-handshake)
- [Scope client defaults](#scope-client-defaults)
- [Read Kubernetes API warnings](#read-kubernetes-api-warnings)
- [Receive manager warnings](#receive-manager-warnings)
- [Inspect a request before sending it](#inspect-a-request-before-sending-it)
- [Supply a response for an object operation](#supply-a-response-for-an-object-operation)
- [Intercept a direct watch](#intercept-a-direct-watch)
- [Supply a watch stream](#supply-a-watch-stream)
- [Read Pod logs](#read-pod-logs)
- [Resolve a kind without hard-coding the served version](#resolve-a-kind-without-hard-coding-the-served-version)
- [Inspect an API failure](#inspect-an-api-failure)
- [Create or patch a named object](#create-or-patch-a-named-object)
- [Change owner references](#change-owner-references)
- [Manage field ownership with server-side apply](#manage-field-ownership-with-server-side-apply)
- [Choose a snapshot and stream changes](#choose-a-snapshot-and-stream-changes)
- [Read just object metadata](#read-just-object-metadata)
- [Read a complete collection](#read-a-complete-collection)
- [Transport and credentials](#transport-and-credentials)
- [Calling the Blood API](#calling-the-blood-api)

Build with `make controller-lab reference`. Both binaries accept
`client ENDPOINT VERB API_VERSION KIND [options]`. Use the exact kind, such
as `Pod` or `Deployment`. The client reads `/api/v1` or `/apis/GROUP/VERSION`
to discover the resource name, scope and status endpoint. The same code
handles custom resources with irregular plurals, such as `Person` → `people`.

These examples assume a disposable API fixture on loopback port 8001.
The last two commands write data.

```sh
.build/controller-lab client 8001 list v1 Pod --namespace=dev --label-selector=app=demo --limit=50
.build/controller-lab client 8001 get apps/v1 Deployment --namespace=dev --name=web
.build/reference client 8001 get rbac.authorization.k8s.io/v1 ClusterRole --name=system:controller:job-controller
.build/controller-lab client 8001 watch lab.example/v1 Person --namespace=dev --resource-version=73

printf '%s\n' '{"status":{"ready":true}}' | \
  .build/controller-lab client 8001 patch lab.example/v1 Person --namespace=dev --name=kai --subresource=status

printf '%s\n' '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"demo","namespace":"dev"},"data":{"greeting":"hello"}}' | \
  .build/controller-lab client 8001 apply v1 ConfigMap --namespace=dev --name=demo --field-manager=example
```

| Verb | Inputs |
| --- | --- |
| `list`, `watch` | Optional `--label-selector`, `--field-selector` and `--resource-version`. For one list page use `--limit` and pass the server's next token as `--continue` on the next call. |
| `get` | `--name` |
| `logs` | `v1 Pod`, `--namespace` and `--name`. Choose a container with `--container` and stream live output with `--follow`. |
| `delete` | `--name` and optional `--precondition-uid` or `--precondition-resource-version`, or both |
| `delete-collection` | Optional `--label-selector` and `--field-selector`. Without selectors this covers the whole chosen scope. |
| `create` | JSON object on stdin. Put the name or generateName in metadata. |
| `update` | `--name` and a replacement JSON object on stdin, including the current resourceVersion when required |
| `patch` | `--name` and `--patch-type=merge` (default), `json` or `strategic`. Supply a JSON object or a JSON Patch operation array for `json`. |
| `create-or-patch`, `create-or-update` | `--name` and a JSON object with only the fields to maintain. Returns an operation and the observed or written object. |
| `set-owner`, `remove-owner` | `--name`, `--owner=VERSION,KIND,NAMESPACE,NAME` and optional `--controller`. A cluster owner uses `-` as its namespace. |
| `apply` | `--name`, `--field-manager` and a JSON object on stdin for server-side apply. Use `--force` only to take ownership of conflicting fields. |

Supply `--namespace` for namespaced resources. Omitting it on list or watch
selects all namespaces. A namespaced collection deletion requires a
concrete namespace. Omit the namespace for cluster-scoped resources.

- `--dry-run` asks the API server to evaluate a write without persisting it.
  For create, update, patch and apply you can also set
  `--field-validation=Ignore|Warn|Strict` and `--field-manager=NAME`.
- Both delete verbs accept `--propagation-policy=Orphan|Background|Foreground`
  and `--grace-period-seconds=N`, including an explicit zero. Object
  preconditions apply only to a named delete.
- A [JSON subresource](../pkg/client/client_subresource.blood) uses the parent's
  URL and discovery data. Use `--subresource=status` for a status update,
  `get apps/v1 Deployment --name=web --namespace=dev --subresource=scale`
  for a Scale, or `create v1 Pod --name=web --namespace=dev --subresource=eviction`
  with a `policy/v1` Eviction. Non-status endpoints must advertise the
  requested verb. For logs, use the [raw stream](#read-pod-logs). Exec,
  attach, port forwarding and proxies are outside this JSON API.
- JSON Patch preserves operation order, JSON Pointer escapes and numeric
  tokens. A strategic merge patch requires support from the resource's API
  server. Prefer a merge patch or apply for a CRD.

The client checks any explicit body identity against the request and
preserves unknown fields and large integer tokens. Successful JSON commands
print a JSON object, or nothing for HTTP 204. A watch prints one JSON
event per line until EOF. An API failure or watch ERROR event exits
nonzero. The caller handles reconnection and expired versions.

## Prefer protobuf for built-in reads

JSON is the default. To prefer protobuf on supported GET, LIST and WATCH requests,
set the option before creating clients or registering a controller.

```blood
let config = ctrl.Config.kubeconfig(controller_runtime.Kubeconfig { path: "lab.kubeconfig" })
config.protobuf = true
let api = config.client()?
defer controller_runtime.ApiClient.close(move api)
let maps = controller_runtime.Resource { version: "v1", kind: "ConfigMap", ns: "dev" }
let snapshot = api.list_objects(maps, controller_runtime.ListOptions { limit: 50 })?
```

An existing client can call `api.use_protobuf(true)` and later
`api.use_protobuf(false)`. A plain controller registration uses
`Registration.protobuf`. No change to a reconciler or its object types
is required. Each eligible page offers `application/vnd.kubernetes.protobuf`
first and accepts JSON from the server. An invalid binary response fails the
request. The client never retries a malformed payload as a different type.

A [full-object read](../test/integration/envtest_protobuf_test.go) uses the
exact API version and kind in the registered schema. Full custom resources,
discovery and unsupported subresources keep their existing formats. A
[metadata projection](../test/integration/envtest_protobuf_metadata_test.go)
can negotiate `PartialObjectMetadata` even for a custom resource. The
client checks the projection before exposing it to callers.

[Direct watches](../test/integration/envtest_protobuf_watch_test.go) return
the same JSON events to the caller whichever format the server selects.
Binary watches require `stream=watch` and use length-prefixed frames.
Errors preserve the API status. A direct caller owns reconnection.
[Managed informers](../test/integration/envtest_protobuf_informer_test.go)
use the same decoder for ordinary watches and streaming initialization.
The [codec guide](../pkg/protobuf/) covers schema versions and size limits.

### Read API registrations

The client can negotiate protobuf for a v1 `CustomResourceDefinition` or
`APIService`, including paginated lists. For example, with `protobuf`
enabled, the two full-object reads below use different representations.

| API version | Kind | Object | Preferred representation |
| --- | --- | --- | --- |
| `apiextensions.k8s.io/v1` | `CustomResourceDefinition` | `greetings.lab.example` | Protobuf |
| `lab.example/v1` | `Greeting` | `dev/welcome` | JSON |

A definition describes the schema. Each instance has its own fields.
The codec uses the Kubernetes schema for the definition, including raw
JSON defaults, schema alternatives and numeric validation bounds.
To fetch only an instance's metadata, use a metadata projection.

The [local API test](../test/integration/envtest_protobuf_registration_test.go)
checks content negotiation, continuation tokens and the decoded results
against JSON reads at the same revision. The [wire tests](../test/wirecontract/extensions_test.go)
cover additional schema shapes independently of admission.

## Decode a detached Kubernetes document

For a single object read from a file, queue or other source, pass its
uncompressed bytes and a byte limit. The [wire decoder](../pkg/runtime/wire_codec.blood)
recognizes JSON and Kubernetes protobuf envelopes. Both must include
`apiVersion` and `kind`. Discovery and cluster credentials are unnecessary.

```blood
let limit = 8388608u64
let doc = controller_runtime.Unstructured.from_wire(data, limit)?
let kind = doc.nested_string(["kind"])?
let name = doc.nested_string(["metadata", "name"])?
```

Use `Unstructured.from_wire` for lists, metadata, Status responses,
unpersisted objects and custom JSON resources. `doc.to_protobuf(limit)?`
encodes a registered version and kind. It rejects unsupported schemas.
`controller_runtime.Object.from_wire(data, limit)?` additionally requires a
stored object's name, UID and resource version. A typed binding can call
`binding.observe_wire(data, limit)?` to check its scope and keep the original
document alongside the typed view.

The [tests](../pkg/runtime/wire_codec_test.blood) cover both encodings,
unregistered JSON, conflicting types, malformed bytes and duplicate fields.
For a network operation keep the client's expected-type and HTTP status
checks. Watch streams use a separate framing protocol.

### Decode into another registered version

Use a [Scheme](../pkg/client/apiutil/scheme.blood) to register a hub,
the served versions and the functions that convert between them.
`decode_versioned` runs the source object's defaulting hook first and
converts through the hub. It does not apply the target's defaults.
For an input list, enable defaulting explicitly for the source item type.

```blood
// After registering both versions and the default function.
scheme.default_items("apps/v1beta1", "Deployment")?
let current = scheme.decode_versioned(data, "apps/v1", 8388608)?
```

For a rule that needs the whole collection, call
`scheme.set_list_default("apps/v1beta1", "Deployment", deployment_list_default)?`.
The hook takes a `ConversionItem` and returns `Result<str, controller_runtime.Error>`.
It runs once on the decoded list before any item changes version, even
when `items` is empty or null. Both version fields refer to the source.
The hook may edit list metadata and item content. It must keep the list
type, null or array shape, item count and the type fields and metadata
at each position. Anonymous items with identical metadata cannot be
distinguished by this check.

The last call to `set_list_default` or `default_items` for the source
item type wins. Without either, lists skip defaulting. Subsequent
conversion retains list metadata, pagination, order and omissions of
item `apiVersion` or `kind`. An unexpected item type rejects the whole
document. The size limit applies to the input, decoded JSON and output,
up to 64 MiB. This API operates on detached documents. It leaves network
reads and other decoding methods unchanged.

The [example](../test/bloodclient/src/scheme_versioned.blood) and
[paired tests](../test/integration/scheme_versioned_codec_test.go) cover
both encodings, the two list hooks and a custom JSON list kind.

## Send protobuf creates and updates

Writes have an independent opt-in. Enable it before creating the client
or building the controller. An existing client can call
`api.use_protobuf_writes(true)`. A plain controller registration uses
`Registration.protobuf_writes`.

```blood
let config = ctrl.Config.kubeconfig(controller_runtime.Kubeconfig { path: "lab.kubeconfig" })
config.protobuf_writes = true
let api = config.client()?
defer controller_runtime.ApiClient.close(move api)
let create = controller_runtime.Operation {
    verb: "create", version: "v1", kind: "ConfigMap", ns: "dev",
}
let saved = api.execute(create, r#"{"metadata":{"name":"settings","namespace":"dev"},"data":{"mode":"warm"}}"#)?
```

The client encodes a parent CREATE or UPDATE when it recognizes both
the resource and its list kind. Updates check the returned name,
namespace and supplied UID. Creates accept a name or a `generateName`
prefix of up to 58 bytes. Creates with other naming rules use JSON.
The server can return a protobuf object, a JSON object or a Status.
A failed write is never replayed in another format.

Full custom resources, unsupported actions and subresources, patches, apply and
delete keep their existing request formats. Interceptors see logical JSON before
encoding. The in-memory fake and scripts keep their JSON contract. Unknown
fields on a registered binary object fail locally. Use JSON for versions
outside the [codec's supported schema](../pkg/protobuf/README.md#scope-and-limits).

The [live write tests](../test/integration/envtest_protobuf_write_test.go)
check both HTTP versions, a body larger than the HTTP/2 flow-control
window, Unicode and binary fields, stale updates, dry-run generated names
and a rejected media type.

### Send create-only requests

The same `protobuf_writes` setting enables binary POST requests for the
following actions. Use the generated action client or call the API client
with the matching version, kind and scope.

| Endpoint | Request |
| --- | --- |
| Core bindings and Pod `/binding` | `v1` Binding |
| Pod `/eviction` | `policy/v1` Eviction |
| ServiceAccount `/token` | `authentication.k8s.io/v1` TokenRequest |
| `authentication.k8s.io/v1` | SelfSubjectReview and TokenReview |
| `authorization.k8s.io/v1` | SelfSubjectAccessReview, SubjectAccessReview, LocalSubjectAccessReview and SelfSubjectRulesReview |

The client checks the discovered resource, verbs, scope and input type.
Binding and eviction can return a success Status. Other calls return the
decision or issued token as a typed object. These transient replies need
no stored resource version. The [local API comparison](../test/integration/envtest_protobuf_action_test.go)
checks generated clients and the bytes sent to Kubernetes.

### Negotiate PATCH responses

Use `api.use_protobuf(true)` or `ctrl.Config.protobuf` to request a protobuf
response when patching a registered parent. JSON Patch, merge patch,
strategic merge patch and server-side apply keep their own request media
types. The client sends the original document unchanged. The server may
return a protobuf or JSON object, including a failure Status. An error
does not replay the write. This works independently of `protobuf_writes`.

The [wire comparison](../test/integration/envtest_protobuf_patch_test.go)
checks each request against its original patch, decodes responses with
the Kubernetes serializer and compares the stored Deployment after a
dry run and a conflict.

### Choose the format for status and scale

For a registered parent resource the client checks discovery before using
protobuf on `/status` or `/scale`. Status must return the parent's type.
Scale must return `autoscaling/v1` `Scale`. The parent still determines the
URL. By default a custom resource and its subresources stay on JSON.
You can [select a registered payload for one endpoint](#bind-a-protobuf-subresource-at-runtime).

| Operation | Setting | Request | Accepted response |
| --- | --- | --- | --- |
| GET | `protobuf` | No body | Protobuf or JSON |
| PATCH, including apply | `protobuf` | Original patch format | Protobuf or JSON |
| PUT | `protobuf_writes` | Protobuf | Protobuf or JSON |

The [live Deployment comparison](../test/integration/envtest_protobuf_subresource_test.go)
checks both subresources, including dry runs, successful writes and a stale
revision that returns HTTP 409 without a second attempt.

### Use the parent type on a named subresource

Some endpoints use the same object type as their parent. With the
[protobuf options](#send-protobuf-creates-and-updates) enabled the client
can also negotiate these operations.

| Parent | Subresource | `protobuf` for GET and PATCH replies | `protobuf_writes` for PUT |
| --- | --- | --- | --- |
| `v1` Namespace | `finalize` | No | Yes |
| `certificates.k8s.io/v1` CertificateSigningRequest | `approval` | Yes | Yes |
| `v1` Pod | `ephemeralcontainers` | Yes | Yes |
| `v1` Pod | `resize` | Yes | Yes |

Use the parent's version, kind, namespace and name in the operation.
For example, to read the current Pod through its resize endpoint, use

```blood
api.use_protobuf(true)
let pod = api.execute(controller_runtime.Operation {
    verb: "get", version: "v1", kind: "Pod", ns: "dev",
    name: "worker", subresource: "resize",
}, "")?
```

Discovery must confirm the collection, scope, endpoint type and verb.
A similarly named custom endpoint does not inherit these settings.
A PUT sends the full parent in its Kubernetes wire format. A PATCH
keeps its own request media type. Neither operation retries the write
in a different format. The [local API comparison](../test/integration/envtest_protobuf_parent_test.go)
checks ten requests using scoped permissions. The three GETs and three
dry-run merge patches leave the stored revisions unchanged. The four PUTs
update exactly the intended objects. The [native tests](../pkg/client/protobuf_parent_test.blood)
exercise mismatched discovery and independent read and write settings.

### Bind a protobuf subresource at runtime

A custom API can serve a built-in type on a named subresource. Pin the
parent collection and the payload version and kind in a
`SubresourceContract` and set `protobuf` on the contract. For example, a
Fleet stores the desired number of workers in its own schema but accepts
a Kubernetes Scale through `/scale`.

```blood
api.use_protobuf(true)
let scale = controller_runtime.SubresourceContract {
    collection: "fleets", version: "autoscaling/v1", kind: "Scale", protobuf: true,
}
let reply = api.execute(controller_runtime.Operation {
    version: "scaling.example/v1", kind: "Fleet", ns: "dev", name: "blue",
    verb: "get", subresource: "scale", subresource_contract: .Some(move scale),
}, "")?
```

The same contract works with `Resource.typed_subresource`. Discovery must
confirm the collection, scope, subresource, advertised verb and payload
type. The mapping is local to the operation or typed binding. Other
operations keep their default formats. The payload must use an existing
[codec](../pkg/protobuf/). The example needs no schema for Fleet itself.

Read negotiation and binary writes have separate switches. Set
`api.use_protobuf_writes(true)` for a binary PUT only when the endpoint
accepts one. A PATCH keeps its own media type. A failed PUT is never
retried as JSON.

The [wire cases](../test/reference/protobuf_binding_test.go) cover Scale
and a custom endpoint returning a Lease. In the [local Kubernetes comparison](../test/integration/envtest_protobuf_binding_test.go),
the CRD accepted a protobuf Scale update and returned the successful
object as JSON. Its stale update returned a protobuf Status with HTTP 409.
The test checks the content type in both directions and verifies that the
parent retains unrelated fields.

## Scale a workload without writing its parent

Use [Scale](../pkg/client/scale.blood) for resources whose discovery document
advertises an `autoscaling/v1` Scale at `/scale`. A read returns the
desired and current counts, selector, UID and resourceVersion. Scaling
to zero is valid. An update sends the observed identity and revision.
On a conflict, read again before deciding whether to retry.

```blood
let target = Resource { version: "apps/v1", kind: "Deployment", ns: "dev" }
let .Some(before) = api.get_scale(target, "demo")? else { return }
let preview = api.update_scale(before, 4, true)?
let saved = api.update_scale(before, preview.desired, false)?
```

For a conditional merge patch, call `api.patch_scale(before, 4, false)?`.
Like `update_scale`, it guards the parent UID and revision. The
[Fleet example](../test/bloodclient/src/fleet.blood) scales a custom
resource with its replica count at `spec.workers.desired`. With
read-your-writes enabled, a [delayed watch](../test/integration/envtest_scale_consistency_test.go)
holds the next cached parent read until it includes the acknowledged
scale change. The upstream comparison registers a typed parent so its
cache read uses the same representation as the write.

For declarative scaling on endpoints that accept server-side apply, use `api.apply_scale(target, "demo", 4, ApplyOptions { field_manager: "scaler" })?`.
Force is opt-in. The [live comparison](../test/integration/envtest_scale_test.go)
grants access only to the named `deployments/scale` endpoint for that
workload. It checks dry-run, a stale write, a successful scale to zero,
forced apply, unchanged status and preservation of the parent's labels.

## Limit API traffic

Set `--api-qps=25 --api-burst=10` on a manager, example controller or the
generic client. A full bucket initially permits ten attempts. It refills
at 25 attempts per second and never holds more than ten. Each setting
accepts an integer from 1 to 100,000. QPS alone selects a burst of one.
Omit both flags to leave requests unthrottled.

All registrations in one manager share the bucket, including discovery,
each ordinary LIST page, live worker reads and writes, runnables and
Event delivery. Watches, streaming initial lists, leader election and
the metrics server's authorization requests use independent paths.
A cancelled wait consumes no token. The limit controls API traffic
independently of worker dispatch and retry scheduling.

In Blood, set `manager.api_qps` and `manager.api_burst` or call
`api.set_api_rate(25, 10)?` on a standalone live client before creating
a pool. Sessions from the pool share the same limiter. Configure it once.
In Go use `Manager.APIQPS` and `Manager.APIBurst` or obtain a client view
with `WithAPIRate(25, 10)`. The [live comparison](../test/integration/envtest_api_rate_limit_test.go)
shares the budget across discovery and four paginated reads. The
[shared tests](../test/conformance/api_rate_limit_test.go) cover controller
contention, cancellation, retry and leadership renewal.

## Retry a read or a failed watch handshake

Use `--api-max-retries=2` to allow up to two extra attempts per ordinary
GET, including discovery, schema downloads and individual LIST pages.
`--api-watch-retries=2` separately covers the HTTP handshake for a watch
or streaming initial list. Both options accept 1–10. Omitting either
leaves that retry policy disabled. The controller's existing reconnect
and reconcile policies continue to apply.

An HTTP 429 or 500–599 response must include one `Retry-After` header
with 0–60 seconds in decimal. The client waits without holding a worker
socket, then sends the same read with fresh credentials. A retry obeys the
API rate limit, cancellation and remaining operation deadline. Initial
watch handshakes bypass throttling. Retried handshakes use a token.
A successful stream belongs to the watch consumer. These options never
replay mutations, Pod logs or events after a watch opens.

Set `manager.api_max_retries` and `manager.api_watch_retries` in Blood
or `Manager.APIMaxRetries` and `Manager.APIWatchRetries` in Go.
For a standalone Blood client, call `api.set_api_max_retries(2)?`
or `api.set_api_watch_retries(2)?` before creating sessions.
Go's `OperatorClient.WithAPIMaxRetries(2)` returns a scoped read client.

The [read](../test/conformance/api_request_retries_test.go) and
[watch](../test/conformance/api_watch_retries_test.go) cases check rejected
headers, token and certificate changes, cancellation and request identity.

## Scope client defaults

Use a [manager client factory](manager.md#configure-a-controllers-worker-clients)
to apply these defaults to every worker of a named controller.

Use `with_defaults` to set a namespace, field owner, field validation or dry-run policy for
a block of calls. This example asks the API server to evaluate an apply
in `dev`. It returns the response without persisting the change.

```blood
let result = api.with_defaults<Object>(ClientDefaults {
    ns: "dev", field_owner: "operator", dry_run: true,
}) { mut scoped =>
    scoped.apply_object(resource, "welcome", fields, ApplyOptions {})?
}?
```

The namespace overrides LIST and collection-delete options. A named
request to a different namespace fails. Cluster-scoped resources still
use their cluster URL. Nested scopes inherit settings. An explicit
per-request field manager wins and an enclosing dry run stays active,
including on DELETE and subresources. The previous settings return when
the block exits, including on error.

Set `ClientDefaults.field_validation` to `"Strict"`, `"Warn"` or `"Ignore"`
for creates, updates and patches, including status and other subresources.
An empty value inherits the surrounding scope. An explicit operation value
takes precedence. An invalid default fails before any request.
For one call with `execute`, set `Operation.inherit_field_validation` to
`false` and leave the mode empty to use the server's own default.

A raw apply patch uses the patch default. The dedicated `apply_object`,
`apply_status` and `apply_scale` helpers follow upstream Apply semantics and
leave it unset. Pass `ApplyOptions.field_validation` explicitly for those
calls. Reads and deletes omit the option. The [wire comparison](../test/reference/client_field_validation_test.go)
checks the query received by a loopback server.

Blood rejects conflicting nested namespaces at entry. The upstream
wrappers handle this case differently for named and collection requests.
A scoped client cannot be moved into a watch or pool. Scope each borrowed
pool session separately. See the [Go comparison](../test/integration/client_defaults_test.go)
and [native examples](../pkg/client/client_defaults_test.blood).

## Read Kubernetes API warnings

A successful API response can carry warnings about a deprecated endpoint
or a field the server ignored. Subscribe on a direct client when the
application needs these notices. By default the client records nothing.

```blood
let notices = controller_runtime.ApiWarnings.new(32)?
defer controller_runtime.ApiWarnings.close(move notices)
let obj = api.with_warnings<Option<controller_runtime.Object>>(notices) { mut scoped =>
    scoped.get_object(resource, "demo")?
}?
```

Read queued records with `notices.try_recv()` until it returns `.None`.
Each `ApiWarning` contains `code`, `agent` and `text`. Check for code
299 and nonempty text if you want the Kubernetes warning logger's usual
filter. The inbox preserves repeated values and order. The server controls
the text, so avoid copying it to logs or metric labels without review.

For a consuming watch, first wrap the client with
`controller_runtime.ApiClient.with_warning_sink(move api, notices)`.
The watch can report warnings before the first event arrives. A pod log
stream reports handshake warnings too. A client with a sink attached
cannot enter a connection pool. Call `with_warnings` inside each checkout
to isolate consumers. Scoped subscriptions restore the previous sink even
when the operation fails. Cache hits and synthetic interceptor replies
have no response headers. This subscription only covers the calling
client, so it leaves the manager’s own traffic alone.

Discovery and each list page can also produce warnings. A final error response can
produce a warning even when the operation fails. Intermediate attempts
handled by the read retry loop, informational responses and trailers
do not deliver records.

Choose a capacity of 1 through 1,024 records. A full inbox drops additional
records without blocking the request. Per response, the client limits
warning headers to 8 KiB and 16 records, with at most 256 bytes of agent
and 2 KiB of text per record. The text limit applies both before and
after decoding encoded words. A malformed field drops its remaining
members. Oversized records are skipped without changing the operation
result. The parser accepts quoted UTF-8 and escapes.
Legacy RFC 2047 encoded words support Q and Base64 encoding with UTF-8,
ISO-8859-1 or US-ASCII. Adjacent words can form one UTF-8 message.
Unsupported charsets and malformed words follow the upstream parser's
literal fallback. The client checks the decoded message for control
characters and invalid UTF-8 before delivery.

See the [wire comparison](../test/reference/api_warnings_contract_test.go)
for HTTP/1.1 and HTTP/2. The [live case](../test/integration/envtest_api_warnings_test.go)
sets `Warn` on the client and overrides it with `Strict` and `Ignore` on
individual dry-run patches. It checks the warnings and HTTP 422 response
and confirms the stored object was unchanged.

#### Handle a warning before an API call returns

Use `api.with_warning_handler` on a direct client when the next operation
depends on observing the previous response’s warnings. The callback
receives an owned `ApiWarning`. Delivery follows wire order and preserves
duplicates. The next list page waits for observation of the previous
page’s warnings. A final error also delivers its warnings before the
caller receives the error.

For example, count code 299 without logging the server’s message.

```blood
let count = std.sync.Atomic.new<u64>(0)
let result = api.with_warning_handler<Option<Option<controller_runtime.Object>>>({ move warning =>
    if warning.code == 299 { let _ = count.fetch_add(1, .SeqCst) }
}) { mut scoped =>
    try scoped.get_object(resource, "demo")
}?
let warnings = count.load(.SeqCst)
```

Here `.Some(.Some(obj))` means the request found an object,
`.Some(.None)` means it was absent and `.None` means the call failed.
Handle errors inside the work block or return a `Result` to retain error
details. The [native tests](../pkg/client/warning_callback_test.blood)
show the same counter with a scripted response.

Run the scope with `std.tasks.PoolTasks`. An inline-only scheduler fails
at setup. The handler runs in one task, cannot reject the response and
must cooperate with cancellation, which can interrupt delivery.

The scoped handler temporarily replaces the outer subscription. A nested
handler receives only its own warnings. On success or failure, the
previous handler or inbox becomes active again. Keep the callback short
and avoid waiting for a later request. The client cannot advance until
the callback finishes. Use [the inbox](#read-kubernetes-api-warnings)
when the request should continue independently of the observer.

The [paired test](../test/reference/warning_callback_contract_test.go)
blocks a callback on a paginated read and a forbidden request. The
[local API test](../test/integration/envtest_api_warnings_test.go)
compares both observers with client-go on four dry-run patches.

## Receive manager warnings

A manager can send the same `ApiWarning` records to one application inbox.
Set the destination before starting the manager and keep the inbox open
until the manager returns.

```blood
let notices = controller_runtime.ApiWarnings.new(64)?
defer controller_runtime.ApiWarnings.close(move notices)
manager.api_warnings = .Some(notices.events())
```

Read the inbox from a scoped task during a long-running watch. The producer
never waits for the reader. A full inbox keeps the earliest records.
Duplicates are meaningful and order is preserved within each response.
Requests from different workers can interleave.

The manager observes discovery, LIST pages, watch handshakes and worker
requests. A shared watch reports each warning once per connection, even
if several controllers subscribe to it. An explicit `api.with_warnings`
subscription on a worker takes precedence for that block. It restores
the manager destination when the block finishes. A cache hit has no HTTP
response. The built-in Lease and Event clients can also send warnings.
Proxy traffic, metrics authorization checks, redirects and intermediate
retries do not deliver records.

`TypedRoute.pool(api)` keeps the manager subscription when a typed worker
pool is built from a managed runnable's client. Ordinary `api.pool` creates
independent sessions. A pool supplied by the application keeps its own
settings.

For a diagnostic that omits server-controlled text, use
[warning codes on stderr](observability.md#api-warning-codes).
The [shared HTTP cases](../test/conformance/manager_api_warnings_test.go)
cover retries, malformed fields, credentials and size limits. The
[local API test](../test/integration/envtest_manager_api_warnings_test.go)
compares the same sequence of warning codes with an upstream manager.

## Inspect a request before sending it

A [client interceptor](../pkg/client/interceptor/client_interceptor.blood) can inspect
a validated operation and its body, permit it, or reject it with a typed
error. The following policy blocks ordinary updates but allows reads.

```blood
fn check_update(op: Operation, _body: str) -> ClientDecision from {} {
    if op.verb == "update" {
        return .Reject { error: Error.terminal("updates disabled") }
    }
    .Proceed
}

let observed = api.with_interceptor<Option<Option<Object>>>(check_update) { mut scoped =>
    try scoped.get_object(resource, "welcome")
}?
```

Checks run in a scoped task under `std.tasks.PoolTasks` and can capture
shareable state. Handle failures inside the block or return a `Result`.
The innermost interceptor runs first, after discovery and defaults and
before the object request or any cache write tracking. Each LIST page
passes through the checks. Payloads can contain confidential data.

The scope includes typed objects and JSON subresources. It excludes
discovery, cache hits, streaming watches, log streams and event recording.
See the [native cases](../pkg/client/interceptor/client_interceptor_test.blood) and
[upstream examples](../test/integration/client_interceptor_test.go).

Use `api.with_response_interceptor<T>(after) { mut scoped => ... }?` to
inspect a completed object request. The callback receives its `Operation`
and a detached `ClientReply` with the HTTP status, effective Kubernetes
code, retry delay and body. Metadata-only responses omit the body.
Return `.Proceed` or `.Reject { error }`. Rejecting a write result cannot
undo a committed mutation. The actual acknowledgement updates cache
consistency before response callbacks run. A preflight rejection or a
transport failure with no reply produces no response callback.

Use `with_request_transform` for JSON Patch arrays and request bodies on
discovered subresources. Object replacements retain the type and metadata.
A status edit may change only status. A JSON Patch callback controls the
whole operation array, including any revision tests.

Use `with_reply_transform` to replace a full object GET or write reply
without changing the type, key or metadata. A structured failure may
change its message while keeping the code, details and retry hints.
A rejected reply cannot undo an acknowledged write. See the
[scoped interceptor examples](../pkg/client/interceptor/) and
[shared cases](../test/conformance/client_intercepts_test.go).

Use `api.with_write_transform<T>(transform) { mut scoped => ... }?` to
inspect, reject or edit the prepared body of a parent CREATE or UPDATE.
The callback gets the effective operation and JSON after discovery and
defaults. Return `.Ok(raw)` or `.Err(error)`. Preserve type, all metadata
and status, including absent fields. An object needs a name, or a generated
name prefix on create. Nested transforms run from the innermost scope
outward. Request policies and fake interceptors see the resulting body.
This hook excludes patches, apply and subresources. Handle sensitive
resource contents carefully. See the [native cases](../pkg/client/interceptor/client_interceptor_write_test.blood)
and [upstream comparison](../test/integration/client_write_transform_test.go).

Use `api.with_patch_transform<T>(transform) { mut scoped => ... }?`
for JSON merge patches, strategic merge patches and server-side apply.
Parent edits preserve identity, metadata, revisions and status, including
absent fields. On `/status`, the hook can edit only an existing status
object. A rejection stops the request locally. Nested scopes follow the
same order as write transforms. JSON Patch arrays and other subresources
bypass this hook. Top-level strategic merge directives are rejected while
the hook is active. See the [typed example](../test/bloodclient/src/patch_transform.blood)
and [live comparison](../test/integration/envtest_patch_transform_test.go).

Use `api.with_get_transform<T>(transform) { mut scoped => ... }?`
for a local view of a successful named GET. Return the complete edited
object in `.Ok(raw)`. Preserve its type, metadata and status. This applies
to full-object reads, including fake clients. It leaves storage unchanged
and excludes lists, subresources, metadata and unsuccessful replies.
Nested response hooks run from the outermost scope inward. See the
[response comparison](../test/integration/client_response_interceptor_test.go)
and [native examples](../pkg/client/interceptor/client_interceptor_reply_test.blood).

For a full-object LIST, `api.with_list_transform<T>(transform)` runs the
callback once per item on each page. The operation includes the effective
selectors and continuation. A typed item may omit its kind and version.
Keep the original presence and value of each, plus metadata and status.
The wrapper preserves page order, revisions and continuation tokens.
An invalid edit rejects the request. The callback should avoid external
side effects because earlier calls cannot be undone. The [example](../test/bloodclient/src/list_transform.blood)
masks only `data.secret`. In the [live comparison](../test/integration/envtest_list_transform_test.go),
another writer changes the fifth object between the first two pages.
All three pages retain the same snapshot. The next unwrapped LIST sees
the change and the unmasked field.

Keep transformations that hide fields scoped to reads. A later full
replacement built from a redacted object can remove the hidden fields.

## Supply a response for an object operation

Use [`with_operation_interceptor`](../pkg/client/interceptor/client_operation.blood)
for one scope. Its callback sees the prepared JSON body, operation and
expected response version and kind. It runs after defaults, discovery,
request transforms and preflight checks. For LIST it runs once per page.

- Return `.Delegate` to try the next enclosing handler, then the client.
- Return `.Reject { error }` to stop with a local error.
- Return `.Reply(OperationReply { status, body })` to supply a response.
  A success needs the expected Kubernetes type and identity. A failure
  can have an empty body or a matching `v1` Status. Set `retry_after_ms`
  to expose a retry hint.

Response hooks and ordinary decoding still apply. A supplied reply does
not advance the cache's write barrier, count as an acknowledged patch or
change the fake tracker. On a live client discovery can still contact the
API. For a fully offline test, supply discovery with `ApiScript` as in the
[executable fixture](../test/bloodclient/src/operation_interceptor.blood).

Create-only actions and POST subresources can supply a typed result with
an object-valued `status`. Binding and Pod eviction use a successful `v1`
Status acknowledgement instead. A supplied result must omit persisted UID
and resource version values. A reply transform can inspect, reject or pass
through a successful action, and cannot change its decision. The
[paired action test](../test/integration/operation_action_test.go) checks
a decision, an eviction and a 429 with a retry delay.

A cache hit, watch stream or Pod log stream bypasses this hook.
See the [example](../pkg/client/interceptor/README.md#supply-an-object-response),
[upstream comparison](../test/integration/operation_interceptor_test.go)
and [native validation cases](../pkg/client/interceptor/client_operation_test.blood).

## Intercept a direct watch

Pass a `WatchInterceptor` to `ApiClient.watch_with(move api, op, move hook)?`
or `ApiClient.watch_typed_with(move api, binding, query, move hook)?`.
The fake and its shared tracker offer `watch_with(resource, move hook)?`.
The optional `before` callback receives a validated operation and can
reject it before discovery, network I/O or fake subscription registration.
The live [typed example](../test/bloodclient/src/watch_interceptor.blood)
restricts the watch to one namespace and masks a value.

`event` runs on the consumer task, without a second queue or background
reader. It can keep or drop an event, reject the stream with a typed error
or return `.Replace { raw }` for a full object. Preserve the API version,
kind, complete metadata and status. The replacement becomes both the
typed value and the observed JSON. A metadata-only watch never supplies
the full payload and does not accept replacement. The optional `bookmark` callback observes progress or rejects the stream.
The `failure_message` callback can replace a terminal diagnostic while
retaining its structured status. Neither hook can silently skip a cursor
or a failure. A dropped change produces no synthetic delete.

Close the stream with `InterceptedWatch.close(move stream)`,
`InterceptedTypedWatch.close(move stream)` or the corresponding fake
method. The [live test](../test/integration/envtest_watch_interceptor_test.go)
checks one server watch, an omitted object, masked add, change and
delete events, and cancellation at the API gateway.

## Supply a watch stream

A [WatchProvider](../pkg/client/interceptor/provided_watch.blood) connects an
application-owned channel to a direct watch. It skips discovery, credential
lookup and network I/O. Use a dedicated channel and send one complete JSON
watch envelope per message, up to 16 MiB. The producer must honor the
requested selectors, resource version and timeout.

```blood
let frames = std.sync.Channel.new<str>(1)
defer std.sync.Channel.release(move frames)
let target = controller_runtime.Resource { version: "v1", kind: "Pod", ns: "dev" }
let source = controller_runtime.WatchProvider { target, frames }
let op = controller_runtime.Operation { verb: "watch", version: "v1", kind: "Pod", ns: "dev" }
let stream = api.watch_from(op, source, controller_runtime.WatchPassThrough {})?
defer controller_runtime.ProvidedWatch.close(move stream)
let _ = frames.send(r#"{"type":"ADDED","object":{"apiVersion":"v1","kind":"Pod","metadata":{"name":"worker","namespace":"dev","uid":"p1","resourceVersion":"7"}}}"#)
std.sync.Channel.close(frames)
let event = stream.next()?
```

Match the target version, kind and scope to the request. Use `"*"` for
all namespaces and `""` for a cluster-scoped resource. The client checks
envelopes and identities before calling the same event hooks as a network
watch. To decode typed objects use
`api.watch_typed_from(binding, query, source, hook)?` and
`ProvidedTypedWatch.close(move stream)`.

Closing the producer or calling `stream.stop()` lets queued frames drain to
`.None`. A rejected request, cancellation or terminal error closes the
channel and wakes blocked senders. Subsequent reads repeat the error.
Release the channel after the stream closes and all producers finish.
The [paired example](../test/bloodclient/src/provided_watch.blood) covers
both APIs and a [Go comparison](../test/integration/provided_watch_test.go).

## Supply Pod logs

Use a [PodLogProvider](../pkg/client/interceptor/provided_logs.blood) to
provide binary chunks from your application. The client matches the
namespace, Pod and container before reading and makes no network requests.
Supply one dedicated bounded channel of
`Result<std.bytes.Bytes, controller_runtime.Error>`. Send `.Ok(bytes)`
for data up to 16 MiB per chunk or `.Err(error)` for a terminal failure.

```blood
let source = controller_runtime.PodLogProvider {
    ns: "dev", pod: "worker", container: "main", chunks,
}
let options = controller_runtime.PodLogOptions { container: "main", follow: true }
let stream = api.stream_pod_logs_from("dev", "worker", options, source,
    controller_runtime.PodLogPassThrough {})?
defer controller_runtime.ProvidedPodLogStream.close(move stream)
let chunk = stream.next()?
```

Close the sender for EOF. `stream.stop()` also closes the channel and
allows queued data to drain. Rejected opens and failures wake producers.
Close the stream and join senders before releasing the channel. The
producer implements options such as timestamps, previous logs, tail and
`limit_bytes`. Use a `PodLogInterceptor` to filter the supplied data.

For a finite request, `api.pod_logs_from(ns, pod, options, max_bytes, source, hook)?`
returns joined bytes. It rejects `follow` and applies the 1 byte to 128 MiB
output limit after filtering. The [example](../test/bloodclient/src/provided_logs.blood)
compares both modes against [client-go](../test/integration/provided_logs_test.go).

## Read Pod logs

`stream_pod_logs_with` lets a [PodLogInterceptor](../pkg/client/interceptor/#intercept-a-stream)
keep, drop, replace or reject byte chunks. Treat chunk boundaries as
arbitrary. One line or Unicode character can span two chunks.

Use the `logs` verb to receive raw bytes. These examples read the
previous container and follow only new output from the current one.

```sh
.build/controller-lab client 8001 logs v1 Pod --namespace=dev --name=api-1 \
  --container=app --previous --timestamps --since-seconds=60 \
  --tail-lines=50 --limit-bytes=1048576
.build/controller-lab client 8001 logs v1 Pod --namespace=dev --name=api-1 \
  --container=app --tail-lines=0 --follow
```

The [log client](../pkg/client/pod_logs.blood) discovers `pods/log` and
requires `get` on that subresource. It never fetches the parent Pod.
Omitting `--tail-lines` leaves the server's default in effect. The CLI
writes bytes to stdout without UTF-8 conversion or a trailing newline.
An HTTP 204 ends the stream successfully with no output. Use `--status-json`
to receive structured API failures on stderr. SIGINT or SIGTERM cancels a
follow call, including while it waits for the response headers.

```blood
let options = controller_runtime.PodLogOptions { container: "app", tail_lines: .Some(50) }
let snapshot = api.pod_logs("dev", "api-1", options, 1024 * 1024)?
```

The last argument caps the entire decoded snapshot at 1 MiB here.
It must be between 1 byte and 128 MiB. A larger response fails the call.
This bound applies locally even if the server ignores `limit_bytes`.
For an unbounded follow call or incremental reads, open
`api.stream_pod_logs("dev", "api-1", options)?` with `follow: true` for
live output. Use `defer controller_runtime.PodLogStream.close(move stream)`
and call `stream.next()?` until `.None`. Each chunk may span partial or
multiple lines.

## Resolve a kind without hard-coding the served version

Use `resolve GROUP KIND` for a REST mapping. Pass `-` for the core group.
Pin a group/version when a particular schema is required.

```sh
.build/controller-lab client 8001 resolve - Node
.build/controller-lab client 8001 resolve apps Deployment
.build/controller-lab client 8001 resolve lab.example Greeting --api-version=lab.example/v1
```

The result contains `apiVersion`, `kind`, `group`, `version`, `resource`
(the plural) and `namespaced`. In Blood, use
`api.resolve_kind("lab.example", "Greeting", "")?`. An empty group
selects core v1. An empty version for a named group checks the preferred
version first, then other advertised versions until a collection matches.
A missing kind can fall through. Malformed discovery or HTTP failures
stop the lookup. Supplying an exact version skips group discovery.

Each client caches discovery. `api.invalidate_group("lab.example")`
clears the group and its versions. `api.invalidate_discovery("lab.example/v1")`
clears just that resource list. The equivalent Go methods are
`ResolveKind`, `InvalidateGroup` and `InvalidateDiscovery`. The [live
comparison](../test/integration/envtest_rest_mapping_test.go) checks the upstream
dynamic REST mapper on core, built-in and custom resources, including an
irregular plural served only in a non-preferred version.

### Run without discovery

A gateway may allow reads and writes to particular Kubernetes resources
while blocking discovery endpoints. Build a `RESTMapper` from trusted
`APIResourceList` documents for the served versions. Include the actual
plural, whether the resource is namespaced and any subresources the
application uses. The [detached mapper](#look-up-kinds-and-resources-in-both-directions)
can import the same documents from a previously populated discovery cache.

Supply the map before the first operation on an `ApiClient`, or before
passing a registration to the manager.

```blood
let mapper = controller_runtime.RESTMapper.new()
mapper.add_discovery(core_list_json, true)?
mapper.add_discovery(greeting_list_json, true)?
api.use_mapper(mapper)?
registration.use_mapper(mapper)?
```

Each call takes a separate snapshot. Later changes to `mapper` have no
effect on clients or registrations already using it. A snapshot holds
1 to 64 versions and at most 4,096 entries, including subresources,
within 1 MiB of normalized discovery JSON. Put the parent and each
subresource in the same version document with matching scope.

Install the map on a pool template or registration before creating
sessions. A borrowed worker or pool session cannot switch maps.
The registration covers static watches, dynamic informers and direct
worker requests. Register every type, including those a worker only reads.
The [example](../test/bloodclient/src/static_mapper.blood) uses this
approach with both built-in and custom resources.

The mapping chooses an API route. The server still authenticates and
authorizes each request. When a kind or version is missing, the fixed
map fails the operation locally. Expiry, invalidation and refresh on a
miss never trigger network discovery. An explicit aggregated discovery
refresh returns an error. A conflict response also leaves the map
unchanged. Read the current object before retrying an optimistic write.

The [client comparison](../test/reference/static_mapper_test.go) uses an
irregular plural, updates `/status` after a conflict and reads a Node at
cluster scope. The [manager comparison](../test/integration/envtest_static_mapper_test.go)
installs a [Go MapperProvider](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/manager#Options)
and a fixed Blood map. Its gateway accepts only a ConfigMap list and
watch and named Greeting reads and patches. Each controller copies the
UID from the cached ConfigMap into a Greeting annotation, once for an
initial object and again for a new object delivered over the watch.

### Look up kinds and resources in both directions

Use a [detached REST mapper](../pkg/client/apiutil/restmapper.blood) to search several
versions without making a network request. Add one `APIResourceList` JSON
document per version or import an entry already cached by the worker.
The last argument marks the group's preferred version.

```blood
let mapper = controller_runtime.RESTMapper.new()
mapper.add_discovery(core_list_json, true)?
mapper.add_cached(api, "apps/v1", true)?
let query = controller_runtime.RESTResource { group: "apps", resource: "deployment" }
let chosen = mapper.kind_for(query)?
let candidates = mapper.rest_mappings("apps", "Deployment", [])?
let singular = mapper.resource_singularizer("deployments")?
```

`kinds_for` and `resources_for` return every matching mapping in discovery
order. `kind_for`, `resource_for` and `rest_mapping` choose one. Reverse
lookups accept a singular or plural and treat an empty group or version
as a wildcard. For `rest_mappings` the empty group means core, and the
version list uses bare versions such as `"v1"`. Results include namespace
scope. Synthetic list-kind mappings describe client-go's guesses and
do not establish a callable API route.

Rebuild the snapshot after discovery changes. Subresources, short names
and categories are excluded. The mapper rejects conflicting aliases in
one version. See the [upstream discovery comparison](../test/integration/restmapper_test.go).

Use the [live mapper](../pkg/client/apiutil/restmapper_live.blood) on an `ApiClient`
to query discovery and refresh cached misses in an operator.

```blood
api.set_refresh_on_miss(true)
let q = controller_runtime.RESTResource { group: "apps", version: "v1", resource: "deployment" }
let chosen = api.kind_for(q)?
let plural = api.resource_for(q)?.resource
let singular = api.resource_singularizer(q)?
let served = api.rest_mappings("apps", "Deployment", [])?
```

Live lookups always use one group. An empty group selects core v1.
Explicit versions keep the requested order. Omitting the version loads
the group's served versions, preferred first. No cluster-wide enumeration
is required. `kinds_for` and `resources_for` return every match.
`rest_mapping` selects one result.

With refresh on miss enabled, a complete miss rechecks previously cached
resource lists once. To refresh successful lookups too, call
`api.set_discovery_ttl(60_000)` for a one-minute interval. This is useful
when Kubernetes starts preferring a new version while the old one is
still served. The first lookup after expiry discards the client's group,
resource and reverse lookup caches together. Discovery remains lazy,
limited to the requested groups and versions. No timer, background
request or object retry is involved. A failed refresh returns an error
before sending the object request.

Changing to a new positive interval discards existing entries. Reapplying
the same setting keeps the current deadline. Set zero to disable expiry,
the default. A pool inherits the interval, with separate caches and
deadlines per member. Existing informer URLs and detached REST mappers
stay unchanged. The [live comparison](../test/integration/envtest_discovery_expiry_test.go)
checks automatic selection of a newly served version against client-go's
explicit mapper reset.

Invalidate the group to reload the served versions immediately. A missing version
evicts its stale entry. Permission errors, malformed results and ambiguous
aliases fail without publishing a partial index. See the
[upstream comparison](../test/integration/restmapper_live_test.go). A
[live comparison](../test/integration/envtest_mapper_refresh_test.go) installs
a new two-version CRD after the client has cached an earlier discovery
response. One miss refreshes the group/version, including an irregular
plural and a cluster-scoped mapping.

### Load the whole discovery catalog

For operators that work across many groups, call
`let report = api.refresh_aggregated_discovery()?`. This explicitly
requests aggregated discovery v2 at `/api` and `/apis`. Successful
refreshes replace the version lists, resource documents and mapping
indexes together. A permission failure, unsupported format, malformed
document or conflicting alias leaves the previous snapshot intact.

`report.current` contains usable group versions. `report.stale` lists
versions marked stale by Kubernetes and excluded from the new snapshot.
Subresources keep the parent's scope and their own response kind,
including cross-group types such as `autoscaling/v1` Scale.
The [live test](../test/integration/envtest_aggregated_discovery_test.go)
compares all served versions with client-go and uses a cached mapping
for a real ConfigMap GET. The [offline oracle](../test/integration/aggregated_discovery_test.go)
covers stale entries and virtual parents.

## Inspect an API failure

Add `--status-json` to a client command to report an API failure as one
Kubernetes `Status` document on stderr with a nonzero exit code. Successful
responses, including earlier watch events, stay on stdout. A malformed
error payload gets a generic diagnostic with the HTTP code. A validated
server message or cause can still contain object data.

In Blood, catch `controller_runtime.Error`. Use `http_code` for the HTTP
response, `code` for the effective API code and `reason` for the Kubernetes
reason. `status_message` and `details` are optional. Details include the
object identity, ordered causes and `retry_after_seconds`. For example,
`err.cause("FieldValueInvalid")` finds the first matching cause with its
field and message. `retry_after_ms` takes the longer delay from the HTTP
header and the validated Status. The Go `APIError` implements `Status()`.

## Create or patch a named object

Use `api.create_or_patch(resource, name, desired_json)?` in Blood or
`OperatorClient.CreateOrPatch` in Go for a named object the operator
may maintain without claiming a controller reference. For owned
dependents, use `api.ensure_controlled` to enforce the parent UID.

```sh
printf '%s\n' '{"data":{"mode":"active"},"metadata":{"labels":{"tier":"local"}}}' | \
  .build/controller-lab client 8001 create-or-patch v1 ConfigMap --namespace=dev --name=settings
```

The call makes a live GET. Confirmed absence permits creation. An existing
object is merge-patched only on drift, with its observed resource version.
Maps preserve unmentioned keys and arrays are complete replacement values.
The helper rejects empty intent, null map members, status changes, supplied
identity and metadata other than labels and annotations. Supply those
labels and annotations as string maps.

A `CreateOrPatchResult` has `operation` and `object`. The possible Blood
operations are `Created`, `Updated`, `Unchanged` and `Terminating`. A
terminating object receives no write. The CLI uses lowercase operation
names. A successful write returns the checked server response, including
admission and defaulting changes. A conflict goes back to the caller
for a fresh read and recomputation.

### Reconcile object fields and status together

For a CRD with a status subresource, opt in with `--with-status`.

```sh
printf '%s\n' '{"spec":{"message":"hello"},"status":{"reason":"Configured"}}' | \
  .build/controller-lab client 8001 create-or-patch lab.example/v1 Greeting \
    --namespace=dev --name=welcome --with-status
```

Use `api.create_or_patch_with_status(resource, name, desired_json)?` in Blood
or compute those fields once with `api.create_or_patch_with(resource, name, changes)?`.
The [callback](../examples/greeting/src/create_or_patch_status_test.blood)
receives a private observation, or a named object without a UID or revision
when missing. Return the desired fields as JSON. Go exposes
`OperatorClient.CreateOrPatchWithStatus` and `CreateOrPatchWith`.
A terminating object skips the callback.

A create sends only the object fields. Reconcile again to set status.
A status-only intent cannot create a missing object. On an existing object,
the helper patches changed fields first, then compares the desired status
to the server response. It uses the returned revision for the `/status`
patch. Omitted status fields survive, arrays replace whole arrays, and
`null` removes an existing status field or the whole status.

The additional outcomes are `UpdatedStatusOnly` and `UpdatedStatus`
(`updatedStatusOnly` and `updatedStatus` in JSON). The two writes are
separate. If another writer changes the revision between them, the
second patch can return 409. Recompute from a fresh read. The first
change remains stored. The [live comparison](../test/integration/envtest_create_patch_status_test.go)
checks these outcomes against a registered Go type and upstream
`controllerutil.CreateOrPatch`.

### Use a full update for changed objects

`create-or-update` takes the same desired subset, returns the same
`CreateOrPatchResult` and uses GET and POST in the same situations.
When an existing object changes, it sends a PUT of the full observation
with the desired values overlaid. This preserves the UID, resourceVersion,
status, unrelated metadata, unknown fields and large numeric values.
The [API-server test](../test/integration/envtest_create_patch_test.go) gives each
client only the matching write verb, then compares results and no-op
decisions with upstream `controllerutil`.

```sh
printf '%s\n' '{"data":{"mode":"active"}}' | \
  .build/controller-lab client 8001 create-or-update v1 ConfigMap --namespace=dev --name=settings
```

In Blood use `api.create_or_update(resource, name, desired_json)?`.
To compute the desired fields from live data, use
`api.create_or_update_with(resource, name, changes)?`. The
[example callback](../examples/greeting/src/create_or_update_test.blood)
has type `fn(Object) -> Result<str, Error>`. For creation it receives
only the type, namespace and name, with an empty UID and revision. For
an existing resource it receives the full observation. Return just
the fields to maintain. A callback error stops the operation before
any write. A terminating object skips the callback. Go exposes
`OperatorClient.CreateOrUpdate` and `CreateOrUpdateWith`.

### Edit a complete Kubernetes object

Use [`create_or_update_edit`](../pkg/controller/controllerutil/create_or_update_edit.blood)
for a PUT or [`create_or_patch_edit`](../pkg/controller/controllerutil/create_or_patch_edit.blood)
for a merge patch. Their callbacks can capture application state. The
input is the full live object, or a named draft after a verified miss.
Edit a copy of `obj.raw` and return the entire JSON object. Omitting a
field removes it. Start from that copy to retain fields you do not own.

```blood
let result = api.create_or_patch_edit(resource, name) { obj =>
    let doc = controller_runtime.Unstructured.new(obj.raw)?
    doc.set_nested_json(["metadata", "labels", "app.kubernetes.io/name"], std.json.encode(app))?
    let _ = doc.remove_nested(["spec", "obsolete"])?
    doc.raw()
}?
```

[Unstructured](../pkg/client/unstructured.blood) takes literal map keys.
Periods and slashes in a label key need no escaping. Missing parents are
created when setting a value. Array or scalar traversal fails. Read
fields with `nested_string`, `nested_bool`, `nested_i64` or `nested_json`.
The JSON reader returns `.None` on a missing path and `.Some("null")`
for an explicit null value. Typed reads reject a null leaf and wrong
types. Integers and unmodified JSON tokens retain their precision.

Both helpers support removing data keys, setting finalizers and editing
owner references. They reject changes to identity, UID, revision or other
server-managed metadata. A callback error sends no write. Terminating
objects skip the callback. PUT preserves status and rejects changes to it.
The patch helper omits status on creation. For an existing object it writes
a changed status separately with the last acknowledged revision. If this
conflicts, the earlier spec change remains committed.

The [standalone Blood client](../test/bloodclient/src/edit.blood)
demonstrates both forms. The [live tests](../test/integration/envtest_create_or_edit_test.go)
grant a single write verb alongside create and get. The
[status comparison](../test/integration/envtest_create_patch_status_test.go)
also checks a concurrent edit between the two patches.

## Change owner references

Use [explicit adoption](../pkg/controller/controllerutil/owner_reference.blood) when your policy
has verified that an existing dependent should belong to this root.
`ensure_controlled` continues to reject adoption. These helpers take two
observations with complete metadata and return `OwnerChange { changed, object }`.

```blood
let options = controller_runtime.OwnerOptions { controller: true, block_owner_deletion: .Some(false) }
let saved = api.set_owner_reference(root, child, options)?
let detached = api.remove_owner_reference(root, saved.object, true)?
```

An ordinary reference is the default. Setting one on a current controller
demotes that link. A controller reference sets `blockOwnerDeletion` to
true unless you override it. The API server may require permission to update
the owner's finalizers for a blocking reference. Passing `true` to removal
restricts it to the matching controller. A missing link is a no-op.

```sh
.build/controller-lab client 8001 set-owner v1 ConfigMap --namespace=dev --name=site \
  --owner=lab.example/v1,Greeting,dev,hello --controller --block-owner-deletion=false
.build/controller-lab client 8001 remove-owner v1 ConfigMap --namespace=dev --name=site \
  --owner=lab.example/v1,Greeting,dev,hello --controller
```

The CLI reads the owner and child and returns the resulting child with a
`changed` flag. A change replaces only the reference array at the observed
child revision. It keeps unrelated fields and reference order. It refuses
a second controller, stale UID, ambiguous links, self-ownership and
cross-namespace links. The owner and dependent must both be live when
setting a reference. Removal also works during deletion. A version
migration needs a verified [owner version](cache.md#route-child-changes-to-an-owner).
A failed write or a response that does not confirm the intended link
returns an error. Re-read before deciding whether to retry.

### Build a dependent in memory

Use [`OwnerReferences`](../pkg/controller/controllerutil/owner_helpers.blood) to prepare a draft
or edit a detached copy. `from_json(raw)?` accepts an object that has no
UID yet. `from_object(child)?` starts from the original JSON of an
observation. `materialize()?` returns a new object with matching metadata
and JSON. These calls perform no I/O.

```blood
let refs = controller_runtime.OwnerReferences.from_object(child)?
refs.set_controller_reference(root, .Some(false))?
let edited = refs.materialize()?
```

As in upstream `controllerutil`, these helpers identify a reference by
API group, kind and name. Setting it again can replace its UID or API
version. `.None` defaults to blocking deletion for controller references
and omits the field for ordinary references. A competing controller
returns `AlreadyOwned`. Check `has_controller_reference()` or
`has_owner_reference(root)?` and use `remove_controller_reference(root)?`
or `remove_owner_reference(root)?` to detach a link. Use the live helpers
above when a UID change must prevent adoption.

## Manage field ownership with server-side apply

Supply the complete set of fields the manager owns on each apply. The
[Blood helper](../pkg/client/apply_object.blood) adds the kind, API version,
name and namespace. Optional metadata accepts string labels and annotations.
The return value is the API server's object, including its revision.

```blood
let target = controller_runtime.Resource { version: "v1", kind: "ConfigMap", ns: "dev" }
let options = controller_runtime.ApplyOptions { field_manager: "settings", field_validation: "Strict" }
let saved = api.apply_object(target, "example", r#"{"data":{"mode":"active"}}"#, options)?
```

Omitting a field can relinquish ownership and remove its value. A conflict
returns to the caller. Set `force: true` only when deliberately taking
ownership. Use `dry_run: true` for a preview. A preview of a new object
can have a UID and no persisted revision. Never use a preview to
authorize a subsequent write.

For a resource with a status subresource, pass only the status value to
`api.apply_status(observed, status_json, options)?`. The helper binds
the observed revision and checks the UID in the reply. A stale revision
fails even when forcing field ownership. The [API-server tests](../test/integration/envtest_apply_test.go)
exercise field removal, concurrent managers, forced transfers, previews and
independent status ownership through upstream, both CLIs and a
[standalone Blood client](../test/bloodclient/src/main.blood).

## Choose a snapshot and stream changes

A LIST can specify `--resource-version-match=Exact` to read a specific
collection revision or `NotOlderThan` to accept a newer snapshot. Supply
`--resource-version=RV` with either option. `Exact` forbids revision zero.
A continuation token already identifies its snapshot, so omit the match
option on subsequent pages. `--all-pages` takes care of this automatically.

```sh
.build/controller-lab client 8001 list v1 ConfigMap --namespace=dev \
  --resource-version=73 --resource-version-match=Exact --limit=250 --all-pages
.build/controller-lab client 8001 watch v1 ConfigMap --namespace=dev \
  --send-initial-events --metadata-only --timeout-seconds=300
```

An ordinary watch can request progress notifications with
`--allow-watch-bookmarks`. For a streaming list, `--send-initial-events`
sets this option and `resourceVersionMatch=NotOlderThan`. You can pass
a starting resourceVersion or omit it. Read the initial `ADDED` events
until the `BOOKMARK` marked `k8s.io/initial-events-end: "true"`, then
continue reading live updates from the same response. The generic client
forwards the events as received and leaves recovery to the caller.

Both LIST and WATCH accept `--timeout-seconds=N`, from 1 to 2,147,483,647.
This requests a server timeout for each HTTP operation, including each
page. Existing client-side transport deadlines still apply. In Blood set
`resource_version_match` and `timeout_seconds` on `ListOptions` or
`Operation`. The watch flags are `Operation.allow_watch_bookmarks` and
`Operation.send_initial_events`. See the [API-server test](../test/integration/envtest_client_stream_test.go)
for a historical read followed by a live metadata stream.

## Read just object metadata

```sh
.build/controller-lab client 8001 list v1 ConfigMap --namespace=dev --metadata-only --all-pages --limit=100
.build/controller-lab client 8001 watch v1 ConfigMap --namespace=dev --metadata-only
```

`--metadata-only` is available on resource `get`, `list` and `watch`.
The client asks for JSON `meta.k8s.io/v1` partial metadata and accepts
ordinary JSON from servers without this representation. It projects
both responses locally before returning them. An empty projected list
has `items: []`, including when kube-apiserver sends `items: null`.
Use `api.get_metadata(resource, name)?` or `ListOptions { metadata_only: true }`
in Blood. The [object](../pkg/client/client_metadata.blood) keeps its original
kind and version for owner references and API requests. Its `raw` field
holds the projected JSON.

Metadata can contain sensitive annotations. A full fallback can also carry
data over the connection. Requesting this projection does not restrict
RBAC permissions or guarantee that payloads never reach the client.

## Read a complete collection

A plain `list` returns one page. To follow continuation tokens automatically
and get a single consistent collection, run

```sh
.build/controller-lab client 8001 list v1 ConfigMap --namespace=dev --all-pages --limit=250
```

The limit is per page. The first request can specify a resourceVersion.
Subsequent requests use the opaque continuation instead, keeping the
selectors and page size. `--all-pages` cannot start from `--continue`.
The default list kind is `KINDList`. For a CRD with a custom `listKind`,
add `--list-kind=Roster` using the actual kind.

The [Blood API](../pkg/client/client_list.blood) returns decoded object metadata
and the original JSON for each item. A complete list keeps all items in
memory and fails without returning a partial snapshot on expiry, duplicate
keys, a repeated cursor or an inconsistent revision. Use `list_page` with
`options.continuation` for bounded page-by-page processing.

```blood
let resource = controller_runtime.Resource { version: "v1", kind: "Pod", ns: "dev" }
let options = controller_runtime.ListOptions { limit: 250, label_selector: "app=web" }
let snapshot = api.list_objects(resource, options)?
```

The result has `items`, `api_version`, `kind`, `resource_version` and
`continuation`. The analogous Go methods are `OperatorClient.ListObjects`
and `ListPage`. In this client, an empty namespace lists all namespaces
for a namespaced kind.

## Transport and credentials

A bare port always means `http://127.0.0.1:PORT` and rejects credential
flags. For a test API with TLS 1.3, use an HTTPS origin and an explicit
PEM CA bundle. A bearer token file is optional.

```sh
.build/controller-lab client https://127.0.0.1:6443 list v1 Namespace \
  --ca-file=./test-ca.pem --token-file=./test-token
```

The client verifies the certificate and host and refuses redirects. File
tokens are reopened for every HTTP request including retries and watch
reconnects. Projected token replacement does not require a process restart.
Token files are bounded at 64 KiB and CA bundles at 4 MiB.

Two explicit endpoint names work with the same commands and operators.

- `in-cluster` uses `KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT`
  and the mounted `ca.crt` and `token` under
  `/var/run/secrets/kubernetes.io/serviceaccount`. The fixture override
  `--service-account-dir=DIR` selects a different mount.
- `kubeconfig --kubeconfig=PATH [--context=NAME]` reads just that trusted
  YAML or JSON file. The default context is `current-context`. Select an
  HTTPS server, a CA file or inline `certificate-authority-data`, and a
  `tokenFile`, inline `token` or [client certificate pair](#use-a-client-certificate).
  Relative paths resolve beside the file. Explicit namespaces still apply.
  Exec plugins, external auth providers and insecure TLS are unsupported.
  A selected `proxy-url` requires the explicit proxy option below.
  There is no ambient home directory or `KUBECONFIG` lookup.
- `kubeconfig --kubeconfig-list=PATH:PATH` selects up to 16 trusted files
  in descending priority on Unix. Each file is limited to 4 MiB. The first
  nonempty `current-context` wins unless `--context` is given. Each named
  context, cluster and user comes entirely from its first definition.
  Later files cannot fill in a missing field in that definition. A CA or
  token file resolves relative to the file that declared it. Choose either
  `--kubeconfig-list` or `--kubeconfig` once.

For a trusted API gateway, add `--kubeconfig-server-options` to either
kubeconfig form or set `Kubeconfig.server_options` in Blood. This enables
a server path such as `https://127.0.0.1:8443/tenant/dev/kubernetes` and
an optional `tls-server-name`. HTTPS connects to the configured endpoint
and keeps its HTTP Host. The override selects the verified DNS name or
IP address. Both the prefix and TLS identity participate in informer
sharing. The [gateway test](../test/integration/envtest_kubeconfig_server_test.go)
uses a DNS-only leaf certificate and a loopback connection.

Use ASCII letters, digits, dot, underscore, hyphen or tilde in each path
segment. Empty segments, `.`, `..`, escapes, query strings and fragments are
rejected. Only the root path may end with a slash. A TLS name must be a DNS
name or bare IP without a port, wildcard, trailing dot or zone.

### Use a restricted identity from kubeconfig

A controller that acts for a tenant can ask Kubernetes to authorize its
requests as a specific user. Both the kubeconfig and the application must
opt in. On the selected kubeconfig user, supply `as` and optionally
`as-uid`, `as-groups` and `as-user-extra`. Keep the existing authentication
credentials. For example, a user entry in a disposable test config could
look like this.

```yaml
users:
- name: operator
  user:
    tokenFile: token
    as: settings-reader
    as-groups: [settings-viewers]
```

Pass `--kubeconfig-impersonation` alongside `--kubeconfig=PATH` or
`--kubeconfig-list=PATHS`. For an SDK client, set the option when
[selecting the cluster](../pkg/ctrl/config.blood).

```blood
let cluster = ctrl.Config.kubeconfig(controller_runtime.Kubeconfig {
    path: "tenant.yaml", impersonation: true,
})
```

The API server authenticates the original caller, checks permission to
impersonate each requested attribute and evaluates the operation with
the selected identity. Limit the grant to the required names and values.
Kubernetes documents [user impersonation and its RBAC rules](https://kubernetes.io/docs/reference/access-authn-authz/user-impersonation/)
and the [kubeconfig fields](https://kubernetes.io/docs/reference/config-api/kubeconfig.v1/#AuthInfo).

The setting applies to discovery, ordinary reads and writes, and watch
connections to the selected API. A denial never triggers a retry under
the original identity. If the selected user requests impersonation and
the application left it disabled, loading the configuration fails.
Enabling the option without a selected `as` user also fails.

Names and values take 1 to 256 printable ASCII bytes with no outside
whitespace. Extra keys take 1 to 128 printable ASCII bytes with no
uppercase letters. The client escapes special bytes in extra header
names and preserves repeated group and extra values. Configure at most
32 groups and 16 extra keys with 32 extra values in total. The serialized
identity headers have an 8 KiB limit. Empty entries are rejected.

The [local API comparison](../test/integration/envtest_kubeconfig_impersonation_test.go)
checks the resulting user, UID, groups and extras through a SelfSubjectReview.
It also gives only the reader group permission to fetch a named object and
only the original service account permission to list the collection.

### Connect through an HTTP, HTTPS or SOCKS5 proxy

Enable `--kubeconfig-proxy` or set `Kubeconfig.proxy = true` to use
the selected cluster's `proxy-url`. Choose `http://proxy.example:8080` for
HTTP CONNECT, `https://proxy.example:443` for HTTPS CONNECT or
`socks5://proxy.example:1080` for SOCKS5. Their default ports are 80, 443
and 1080. Use brackets for IPv6. Both the flag and the selected URL are
required. Paths (including a trailing slash), query strings, fragments,
redirects and `socks5h://` are unsupported. The Blood client ignores
proxy environment variables.

For HTTPS, supply a separate PEM trust bundle with
`--kubeconfig-proxy-ca-file=FILE` (`Kubeconfig.proxy_ca_file`). Relative
paths start at the process working directory. The gateway must support
TLS 1.3 and HTTP/1.1 CONNECT. Proxy verification uses the proxy hostname
unless `--kubeconfig-proxy-server-name=NAME` (`proxy_server_name`)
specifies a DNS name or IP. The outer handshake never sends a Kubernetes
client certificate. Inside the tunnel the API still uses its own CA,
identity and credentials. Both handshakes share the setup deadline.
Proxy TLS settings are valid only with an HTTPS proxy.

For Basic proxy authentication, add `--kubeconfig-proxy-auth` alongside
`--kubeconfig-proxy` or set both `Kubeconfig.proxy` and `proxy_auth`.
Include credentials as `https://USER:PASSWORD@proxy.example` or
`http://USER:PASSWORD@proxy.example:8080` on the selected cluster. The client sends Basic credentials on each CONNECT without waiting
for a challenge. **An HTTP proxy receives these credentials in cleartext.**
Enable this only on a trusted network. Each component must decode to 1–256
UTF-8 bytes with no control characters. Percent-encode reserved characters
and non-ASCII bytes. A literal plus remains a plus. Usernames cannot contain
a colon. The gateway credential is never forwarded to the API server.

For authenticated SOCKS5, enable the same two flags and specify
`socks5://USER:PASSWORD@proxy.example:1080`. Each decoded field must be
1–255 UTF-8 bytes. The client offers only username/password authentication
and rejects a downgrade. **SOCKS5 also sends proxy credentials in cleartext.**
Use a trusted hop. Without credentials, the client offers only anonymous
access. For DNS targets the proxy resolves the server name. IPv4 and IPv6
literals use the corresponding binary address form.

The client resolves the proxy and sends `CONNECT` for the API host and port.
The proxy sees that destination. The TLS handshake, certificate verification,
optional client authentication, HTTP/2 negotiation, request paths and bearer
tokens run inside the tunnel. A gateway prefix or TLS verification name
still needs `--kubeconfig-server-options`. A failed tunnel never causes
a direct connection. A dedicated election client must opt in separately
through its own `Kubeconfig`.

The [HTTP CONNECT](../test/integration/envtest_kubeconfig_proxy_test.go),
[HTTPS CONNECT](../test/integration/envtest_kubeconfig_https_proxy_test.go) and
[SOCKS5](../test/integration/envtest_kubeconfig_socks_test.go) tests route an API
hostname that only the test proxy recognizes. After the first successful
reconciliation they cut all tunnels, change the desired state and check
recovery under both token and certificate authentication. The upstream
comparison uses a client-go Dial hook for the separate HTTPS proxy trust
profile. The Blood client performs both TLS exchanges natively.

Use just one credential mode. Both examples select isolated test files.

```sh
.build/controller-lab client kubeconfig list v1 ConfigMap --namespace=dev \
  --kubeconfig=./fixture.yaml --context=lab
.build/controller-lab client kubeconfig list v1 ConfigMap --namespace=dev \
  --kubeconfig-list=./contexts.yaml:./cluster/config:./user/config
```

### Use a client certificate

For a test API configured for [Kubernetes client certificates](https://kubernetes.io/docs/reference/access-authn-authz/authentication/#x509-client-certificates),
use only a disposable identity with the permissions required by the operator.

```sh
.build/controller-lab client https://127.0.0.1:6443 list v1 ConfigMap --namespace=dev \
  --ca-file=./ca.crt --client-cert-file=./user.crt --client-key-file=./user.key
```

A [kubeconfig user](https://kubernetes.io/docs/reference/config-api/kubeconfig.v1/#AuthInfo)
can instead supply `client-certificate` and `client-key` as paths, or
`client-certificate-data` and `client-key-data` as base64-encoded PEM.
Use one complete pair. Mixing paths and embedded fields, combining a
certificate with a token, or adding a pair to `in-cluster` is rejected.

The [Blood client](../pkg/client/config/client_certificate.blood) accepts a leaf-first
chain and an unencrypted PEM key. Each input is limited to 1 MiB, and the
encoded chain to eight certificates and 64 KiB. Supported keys are P-256,
P-384, Ed25519 and two-prime RSA from 2048 to 4096 bits. The client checks that
the private key matches the leaf, checks validity dates and usage, verifies
the server and requires a compatible request for the client certificate.
A failed handshake never falls back to anonymous HTTP.

Use `ApiClient.open_mtls(endpoint, ca_file, cert_file, key_file)` or
`ApiClient.open_mtls_http2(...)`. For controllers, set
`Registration.client_cert_file` and `Registration.client_key_file` alongside
`ca_file`. The kubeconfig constructors also accept certificate users and
require a clock. By default, workers retain the selected identity across
reconnects and graceful shutdown. The
[native TLS extension](../scripts/blood-tls-client/README.md) is experimental.

For file-backed pairs, add `--reload-client-certificate` to reread both
files before each new TLS connection. This works with direct paths and
the selected kubeconfig user's original resolved paths. Embedded data and
token credentials cannot use the option. The replacement key must match
its certificate and the encoded leaf subject must match the initial
subject. A missing, incomplete or incompatible pair fails the connection
attempt. There is no fallback to the old key. Publish a matched pair
together, for example by switching one directory symlink.

With that option alone, existing sockets keep their original identity until
reconnection. The runtime does not poll the files or reload the server CA
or kubeconfig. The [live renewal test](../test/integration/envtest_client_reload_test.go)
checks certificate identifiers in API audit metadata after a disconnect.

Use `Registration.reload_client_certificate`,
`Kubeconfig.reload_client_certificate` or
`ApiClient.open_mtls_reloading(endpoint, ca_file, cert_file, key_file, http2)`.
The Go host uses `RunOptions.ReloadClientCertificate`.

For active managed watches, combine `--reload-client-certificate` with
`--client-certificate-refresh-ms=60000`. The interval is 50 to 3,600,000 ms.
A valid replacement resumes a managed watch from its last completed
revision. An incomplete streaming snapshot restarts from the beginning.
Unchanged or invalid material leaves healthy streams open. A reusable
worker connection checks for changed credentials before its next request
once the interval elapses. In-flight mutations finish on their original
connection. One-shot client watches and log streams do not auto-resume.

Set `client_certificate_refresh_ms` on `Registration`, `Kubeconfig` or
`ElectionClientConfig`, or use `ApiClient.open_mtls_refreshing(endpoint,
ca_file, cert_file, key_file, http2, interval_ms)`. The
[active renewal test](../test/integration/envtest_client_refresh_test.go) changes a
mounted key pair without disconnecting the client. API audit records identify
the certificate on each new watch and on subsequent mutations.

### Require HTTP/2

The default is HTTP/1.1. Add `--http2` to an HTTPS, `in-cluster` or
`kubeconfig` command to require HTTP/2 via TLS ALPN. For example, with
isolated test credentials and a Pod that has one container, run

```sh
.build/controller-lab client kubeconfig logs v1 Pod --namespace=dev --name=api-1 \
  --follow --kubeconfig=./fixture.yaml --http2
.build/greeting kubeconfig dev --watch --workers=4 --conditions \
  --kubeconfig=./fixture.yaml --http2
```

A plain port, an untrusted peer or failed protocol negotiation stops the
request before it can send an HTTP credential. Blood exposes
`ApiClient.open_http2(endpoint, ca_file, token_file)`,
`ApiClient.from_kubeconfig_http2(selector)` and `Registration.http2`.
The [transport](../pkg/client/transport/http2.blood) uses Blood's HTTP/2 and HPACK
codec. It streams request bodies under flow control and marks the
Authorization header as never indexed. Workers reuse connections
sequentially. Concurrent workers and watches have separate sockets.
A reset or GOAWAY cannot cause the transport to resend a mutation.
Higher-level controllers still follow their configured retry policies.

Blood handles [TLS](../pkg/client/transport/secure.blood), HTTP/1.1, HTTP/2 and gzip in process.
**Use test credentials only.** The [Blood TLS maintainers](https://github.com/anomalyco/blood/blob/v0.0.25/pkg/tls/README.md)
describe the library as early pre-alpha and unaudited and warn against
production use.

## Calling the Blood API

The [client](../pkg/client/client.blood) takes an `Operation` and a JSON body
or an empty string. This example runs inside a function with the same
providers and error handling as [main](../cmd/controller-lab/src/main.blood).

```blood
let api = controller_runtime.ApiClient.open("8001", "", "")?
defer controller_runtime.ApiClient.close(move api)
let op = controller_runtime.Operation { verb: "list", version: "v1", kind: "Pod", ns: "dev" }
let pods = api.execute(op, "")?
std.sys.Stdio.write_out(pods)?
```

Reuse the client for sequential calls. It caches discovery per group/version
and can reuse its connection. Use `api.invalidate_discovery(version)` to
refresh one version on the next client call. Live informer URLs stay bound.

Set `api.set_refresh_on_miss(true)` when another controller can install a
kind or subresource after startup. On a missing mapping in a cached API
version the client refreshes discovery once, before issuing the operation.
It never replays an object request. A named 404, a scope mismatch and a
disallowed verb do not trigger a refresh. The Go worker exposes
`WithDiscoveryRefresh()`. The Greeting example enables this behavior with
`--refresh-discovery`. A populated discovery verb list for `status` must
allow the requested operation.


`controller_runtime.ApiClient.from_kubeconfig(config)?` and
`controller_runtime.Registration.from_kubeconfig(config, resource, labels)`
take a `controller_runtime.Kubeconfig { path: "./fixture.yaml", context: "lab" }`.
Open one client per concurrent worker. For a watch,
`controller_runtime.ApiClient.watch(move api, op)?` consumes the client.
Use `defer controller_runtime.ApiWatch.close(move stream)` on the returned
[stream](../pkg/client/client_watch.blood) and call `stream.next()?` for each
event. See the [CLI adapter](../pkg/client/client_cli.blood) for both lifetimes.

Catch `controller_runtime.Error { code, reason, .. }` to handle API failures
by their Kubernetes Status fields. For example, a conflict can trigger a
fresh read and an expired watch can trigger a new list. If the server
omits the Status code, the client uses the HTTP error code when available.
Local validation errors have code zero.
