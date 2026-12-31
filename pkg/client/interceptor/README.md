# Scoped client interceptors

Use `controller_runtime.ApiClient` to apply policies to one unit of work. The
object hooks need `std.tasks.Tasks` with a concurrent scheduler such as
`std.tasks.PoolTasks`. The client removes each hook and joins its task at
scope exit. Keep values captured by policy callbacks shareable. Treat
request and reply bodies as sensitive.

A cancelled child request closes its hook's input. When the scope exits
it cancels the hook task before joining, so a cooperative provider can
leave a blocked wait. The original client can be used again. The
[cancellation tests](client_interceptor_cancel_test.blood) also check that
a delayed reply cannot answer the next request for the same key.

## Supply an object response

For a one-off test of a missing ConfigMap, scope the response to its exact
operation. This example asks the client to return a 404 for a GET of
`dev/optional`. All other calls proceed normally.

```blood
let op = controller_runtime.Operation {
    verb: "get", version: "v1", kind: "ConfigMap", ns: "dev", name: "optional",
}
let result = api.with_operation_interceptor<Option<str>>({ request =>
    let action = request.op
    if action.verb == "get" && action.version == "v1" && action.kind == "ConfigMap" &&
        action.ns == "dev" && action.name == "optional" && action.subresource.is_empty() && !action.status {
        return .Reply(controller_runtime.OperationReply { status: 404 })
    }
    .Delegate
}) { mut scoped =>
    let body: Option<str> = try scoped.execute(op, "")
    body
}?
```

`try` collapses any failure into `.None`. Use a typed result if the caller
needs to distinguish NotFound from other failures. Discovery can still run
before the callback. A supplied reply goes through response policies and
validation without changing storage. See the [API](client_operation.blood)
and [native examples](client_operation_test.blood).

For create-only actions and POST subresources, supply the expected type
with an object-valued `status`. Binding and Pod eviction take a `v1` Status
acknowledgement. Synthetic actions cannot carry a persisted UID or resource
version. A reply transform can reject a successful action or return the
same decision. See the [action tests](client_action_reply_test.blood).

## Rewrite a JSON Patch before sending it

Inside an operator with a mutable client and a validated `Operation` named
`op`, the following scope prepends a revision test to an empty JSON Patch.
The callback can inspect the effective namespace, name and subresource.
It receives no transport configuration or authentication headers.

```blood
let patch = r#"[{"op":"test","path":"/metadata/resourceVersion","value":"42"},{"op":"add","path":"/status/ready","value":true}]"#
let accepted = api.with_request_transform<bool>({ operation, body =>
    if operation.status && operation.patch_type == "json" && body == "[]" {
        return Result.Ok(patch.clone())
    }
    Result.Err(controller_runtime.Error { message: "unexpected patch" })
}) { mut scoped =>
    let reply: Option<str> = try scoped.execute(op, "[]")
    reply.is_some()
}?
```

The example reduces the result to a boolean. Return a `Result` from the
work callback to carry a specific error back to the caller. A rejected
request prevents delegation. Discovery can already have happened.

* `with_request_transform` accepts create, update, patch and apply,
  including discovered JSON subresources. Object replacements preserve
  GVK and metadata. Status requests may change only status. Other object
  requests must preserve status. JSON Patch replaces the complete
  operation array. A trusted callback can remove preconditions, so
  explicitly retain any required tests.
* Request transforms run from the innermost scope out. The
  `with_interceptor` request checks see the resulting body.
* Use `with_write_transform` or `with_patch_transform` to keep the narrower
  parent-write and merge-patch policies. The latter also supports limited
  edits to existing status objects.

## Replace a delegated response

```blood
let result = api.with_reply_transform<bool>({ operation, reply =>
    if reply.http_code == 409 && reply.code == 409 {
        let masked = controller_runtime.set_review_field(reply.body, "message", r#""conflict""#)
            ?? return Result.Err(controller_runtime.Error { message: "invalid conflict" })
        return Result.Ok(move masked)
    }
    Result.Ok(reply.body.clone())
}) { mut scoped =>
    let reply: Option<str> = try scoped.execute(op, body)
    reply.is_some()
}?
```

The callback receives a detached `ClientReply` with `http_code`, effective
`code`, `retry_after_ms` and `body`. Reply hooks run from the outermost
scope in. The original acknowledgement drives cache consistency and
write accounting before any substitution. A reply rejection cannot undo
a write. Avoid replaying an acknowledged write.

On full-object GET and write replies, preserve the discovered type, key
and complete metadata. A structured v1 Status failure with code 400–599
permits only a message change. A callback can reject an unstructured
failure. It cannot turn one into success. Empty 204, DELETE, LIST,
metadata-only and streaming replies bypass this transform. Use
`with_response_interceptor` for observation or rejection,
`with_list_transform` for list items and `with_get_transform` for the
narrower GET policy. A transport failure produces no delegated reply.

## Intercept a stream

`ApiClient.watch_with(move api, op, move hook)` consumes the client.
Implement `WatchInterceptor.event` to keep, drop, replace or reject data
events. The optional `bookmark` receives the raw progress object and can
reject it, without changing its cursor. The optional `failure_message`
receives a terminal error and returns `Option<str>` to replace the
diagnostic. A replacement preserves code, retry hints and structured
details. Always call `InterceptedWatch.close(move stream)`.

A pod log stream borrows the client only while opening. The callback
sees arbitrary bytes. This example suppresses the entire payload.

```blood
struct SuppressLogs {}

impl controller_runtime.PodLogInterceptor for SuppressLogs {
    fn chunk(h: SuppressLogs, data: [u8]) -> controller_runtime.LogDecision {
        .Drop
    }
}
```

```blood
let stream = api.stream_pod_logs_with("dev", "worker", options, SuppressLogs {})?
defer controller_runtime.InterceptedPodLogStream.close(move stream)
loop {
    let .Some(chunk) = stream.next()? else { break }
    std.sys.Stdio.write_out(chunk)?
}
```

`LogDecision` supports `Keep`, `Drop`, `Replace { data: std.bytes.Bytes }`
and `Reject { error: Error }`. Replacements are capped at 16 MiB per chunk.
A chunk can split a line, token or Unicode character. For both streams
a terminal rejection stops reads and subsequent calls return the same
failure. Optional `before` hooks can reject before discovery.

## Provide a watch

Use `api.watch_from(op, source, hook)` or
`api.watch_typed_from(binding, query, source, hook)` with a
[WatchProvider](provided_watch.blood) to supply the entire stream.
Pass `WatchPassThrough {}` to retain the built-in validation without a
custom filter. Supply one JSON event per channel send. Use a separate
channel per stream. The producer implements selectors, cursor and
timeout semantics. See the [provider example](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/client.md#supply-a-watch-stream)
for ownership and cancellation.

## Provide binary Pod logs

Call `api.stream_pod_logs_from` for a stream or `api.pod_logs_from` for a
bounded finite result. Use [PodLogProvider](provided_logs.blood) with
a dedicated channel of binary chunks and `PodLogPassThrough {}` or a
custom `PodLogInterceptor`. See the [provider example](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/client.md#supply-pod-logs)
for limits and channel ownership.

## Local sample

`controller-lab client` accepts `--intercept-request` and
`--intercept-response`. Provide a single JSON envelope on stdin. Include
`request` for a body verb, `replacement` for a request transform and
`response` for a reply transform. The independent stream option
`--intercept-stream=redact` replaces the exact watch field
`data.secret`, masks stream failure messages and replaces non-CR/LF log
bytes with asterisks. Other fields, including Status details and
bookmarks, can still contain sensitive information.

The offline examples in `client_transform_test.blood` exercise the public
API with scripted responses and require no Kubernetes credentials.
