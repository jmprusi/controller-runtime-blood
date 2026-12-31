# Test a reconciler offline

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Reconcile against an in-memory object store](#reconcile-against-an-in-memory-object-store)
- [Default fields in an offline CRD](#default-fields-in-an-offline-crd)
- [Track apply ownership in the fake](#track-apply-ownership-in-the-fake)

A [scripted client](../pkg/client/fake/api_script.blood) lets a Blood test call the
actual operator with a controlled sequence of discovery and object replies.
It has no network endpoint and cannot fall back to a live API. Start with
the [standalone tests](../examples/greeting/src/operator_test.blood).

```sh
make test-offline
```

Pass the observed root to `Object.from_json`. Use `ApiScript.new(steps)?`
and `script.client()` to run the callback, then call `script.verify()?`.
Each `ApiStep` specifies an exact method and path, including the query,
plus an HTTP status and reply body. Set `interrupted: true` for a transport
error or `retry_after_ms` for server backoff. A watch reply can contain
several events and ends at EOF. The script checks request order and count
even if the callback handles a mismatch. The resulting records include
the request body, content type and Accept value.

This checks the client and policy in one process. It leaves storage,
admission, defaulting, RBAC and watch recovery to the API-server tests.

## Reconcile against an in-memory object store

The [Blood fake client](../pkg/client/fake/api_fake.blood) supports tests where
the next result depends on a previous write. Register the discovered
resources explicitly. Each client opened from one fake has its own
discovery cache and the same underlying objects.

```blood
let fake = controller_runtime.ApiFake.new([
    controller_runtime.FakeResource {
        descriptor: greeting_v1_type(), plural: "greetings", status: true,
        index_fields: ["spec.message", "metadata.namespace"],
    },
    controller_runtime.FakeResource {
        descriptor: controller_runtime.SchemeType { version: "v1", kind: "ConfigMap", namespaced: true },
        plural: "configmaps",
    },
])?
defer controller_runtime.ApiFake.close(move fake)
let api = fake.client()
defer controller_runtime.ApiClient.close(move api)
```

Populate it with regular create operations. It supports GET, LIST by
namespace or across namespaces, CREATE, UPDATE, JSON merge patch, JSON Patch,
DELETE and collection deletion. The store assigns deterministic UIDs and monotonically increasing
revisions. It checks stale writes and deletion preconditions, respects
finalizers and isolates `/status` when enabled. Versions have independent
storage.

To share the store across tasks, borrow `let tracker = fake.tracker()`
before forking. Each task can create a `tracker.session()` and open an
independent client with `session.client()`. Close the client, session and
any watches in their owning tasks. Keep the original fake open until all
tasks have joined. Revisions and committed watch events are shared. Client
defaults, interceptors and discovery caches stay local to the client.

The [upstream comparison](../test/integration/fake_tracker_test.go) checks visibility,
stale updates and independent concurrent writers. The
[Blood checks](../pkg/client/fake/api_fake_tracker_test.blood) also race two updates
of the same revision. The tracker performs the revision check and mutation
under one lock so only one update can succeed.

### Create objects with generated names

For a raw create, omit `metadata.name` and set `metadata.generateName` to
a DNS-style prefix such as `"worker-"`. For `api.create_typed`, pass an
empty name and `CreateOptions { generate_name: "worker-" }`. Use the
returned name for later reads. Typed prefixes can be up to 58 bytes.
A raw create keeps the original prefix in metadata and uses its first
58 bytes for the generated name.

The fake adds a deterministic five-character suffix from a counter shared
by all clients using that store. An explicit name takes precedence on
a raw create. A generated create tries up to seven candidates on
`AlreadyExists`. Other errors return immediately. Collisions consume no
resource versions and publish no watch events.

The upstream fake treats dry-run creation as a no-op. The Blood fake
also stores nothing and returns no object. A typed create needs an object
with a UID, so it returns an error on this empty response. Use a raw
operation to test a fake dry run or [envtest](envtest.md) to check
a server-generated preview. See the [paired comparison](../test/integration/fake_generated_test.go)
and [native tests](../pkg/client/fake/api_fake_generated_test.blood).

### Choose generation behavior

The fake normally sets `metadata.generation` to 1 for a new object with a
spec. Changing that spec advances generation. For tests that seed a
particular value and expect the controller-runtime fake's behavior, set
`preserve_generation: true` on that `FakeResource`. The value supplied at
creation stays fixed, including when it was absent. Later attempts to set
generation explicitly have no effect. Resource versions still advance on
committed writes. See the [generation tests](../pkg/client/fake/api_fake_generation_test.blood).

### Provide storage

To replace storage, use `ApiFake.with_object_tracker<T>` with
`std.tasks.PoolTasks`. Pass the resource registrations, initial `FakeRows`,
a synchronous storage callback and the test body. The callback takes
`(mut FakeRows, TrackerRequest)` and returns `Result<Vec<str>, Error>`.
Use `state.delegate(request)` to keep the default behavior for selected
operations. Inspect the store with `fake.tracker().storage_snapshot()?`.

The [provider](../pkg/client/fake/api_fake_custom.blood) controls reads, writes,
deletions and watch admission. The fake still assigns revisions, applies
defaults, handles selectors and sends watch events after a valid commit.
A failed operation discards the candidate row. Collection deletion
commits one row at a time. Avoid calling the client recursively from the
callback. The fake copies the store for each operation, so use small
fixtures. Cancellation during an exchange closes that backend. Custom
stores also support apply ownership and the built-in subresources below.
See the [shared-session tests](../pkg/client/fake/api_fake_custom_test.blood)
and [upstream comparison](../test/integration/fake_custom_tracker_test.go).

For [apply](../pkg/client/fake/api_fake_custom_apply_test.blood), inspect
`TrackerRequest.apply` on a persistent Create or Patch to accept or reject
the field manager and force setting. The fake computes ownership and
conflicts before calling the writer. It commits ownership, revision and
event only after reading back the proposed image. A failed write, failed
verification or dry run leaves all three unchanged. Seeded objects use the
fake's ordinary writer rules and ignore supplied `managedFields`. The
[upstream tests](../test/integration/fake_custom_apply_test.go) use a
field-managed tracker.

Register [built-in subresources](../pkg/client/fake/api_fake_subresource.blood)
explicitly with `FakeResource.subresources`. The [upstream comparison](../test/integration/fake_subresources_test.go)
covers all three endpoints. Two differences matter for [custom storage](../test/integration/fake_custom_subresources_test.go).
The pinned Go fake can delete a Pod on dry-run eviction and can apply a
patch with an explicit scale body to a separate Scale row. Blood preserves
the Pod on dry run and always writes replica changes through the parent.
See the [native cases](../pkg/client/fake/api_fake_custom_endpoints_test.blood).

- `["scale"]` on a Deployment, ReplicaSet, StatefulSet or
  ReplicationController supports Get, Update, JSON or merge patch and
  Apply. Only `spec.replicas` changes on the parent. A dry run previews
  the result without a watch event. As with the Go fake, scale apply is
  a parent update and does not model ownership conflicts on that endpoint.
  The Blood fake returns a usable Kubernetes label selector. The pinned
  Go fake prints a Go representation of structured app selectors.
- `["eviction"]` on a Pod respects deletion preconditions, dry runs and
  finalizers. It does not evaluate disruption budgets.
- `["token"]` on a ServiceAccount returns the same fixed test token and
  expiry as the Go fake. The value cannot authenticate to Kubernetes.

On LIST, combine label selectors with equality filters on registered
`index_fields`. For example, `labelSelector=team=blue` and
`fieldSelector=spec.message=hello,metadata.namespace=dev` require all three
conditions. Both `=` and `==` are supported for fields. Each query evaluates
the current object, so a patch can change its membership. Unregistered
fields, other query options and wire-level WATCH fail explicitly.

## Default fields in an offline CRD

For a handwritten [FakeResource](../pkg/client/fake/api_fake.blood), supply
`defaults` alongside its descriptor and plural. For example, the following
rules create a missing spec, default its replicas, keep a nullable mode
and enable each worker that omits its flag.

```blood
let defaults = controller_runtime.FakeDefaults.new()
defaults.set(["spec"], "{}")?
defaults.set(["spec", "replicas"], "3")?
defaults.set_nullable(["spec", "mode"], "\"auto\"")?
defaults.set(["spec", "workers", "[]", "enabled"], "true")?
```

Each path component names one property. `[]` means each array element.
A missing parent stays absent unless it has an explicit default of its own.
`set` replaces an absent field or null. `set_nullable` preserves explicit
nulls. Zero, false and empty strings survive. The fake applies these
rules on parent writes. Omitted defaults remain available for other
apply managers to claim, and can return when an owner drops them.

Use non-null JSON values of at most 64 KiB each, with up to 1,024 rules
and 1 MiB of defaults total per kind. Paths start at `spec` and contain
at most 32 components of up to 256 bytes each. Dynamic map keys, status
defaults and full admission validation still require a test API server.
See [offline tests](../pkg/client/fake/api_fake_defaults_test.blood) and the
[example client](../test/bloodclient/src/generated_defaults.blood).

## Track apply ownership in the fake

Enable `apply: true` per `FakeResource` for [server-side apply tests](../pkg/client/fake/api_fake_apply_test.blood).
Use the same `api.apply_object` and `api.apply_status` calls as on the
server. A manager can create an object, share ownership by applying
an equal value, relinquish a field by omission or force a conflicting
transfer. The fake tracks map fields independently. Arrays are
atomic by default. Dry runs preview the result without changing ownership,
revision or watch history. Identical reapplication is a no-op.

The fake supports JSON intent, labels and annotations, with a separate
status field set on registrations that enable `status`. It rejects null
field values, map-to-scalar shape changes and field validation options.
The [pinned Go fake](../test/integration/fake_apply_test.go) can assign
unchanged spec fields to a status writer. Blood follows the
[API server](../test/integration/envtest_apply_test.go) here so a status writer
cannot take ownership of spec fields.

For a list of objects with stable identities, declare its merge key. A
nested rule descends through the matching row in the parent list.

```blood
let rules = controller_runtime.FakeApplyLists.new()
rules.merge_list("spec.template.spec.containers", "name")?
rules.merge_list("spec.template.spec.containers.env", "name")?
let fake = controller_runtime.ApiFake.new([controller_runtime.FakeResource {
    descriptor, plural: "deployments", apply: true, apply_lists: rules,
    return_managed_fields: true, status: true,
}])?
```

Two managers can now own different containers or different variables
inside one container. Forcing a conflicting image change transfers that
field. Omitting the last owned field of a row can remove the row.
The [live Deployment test](../test/integration/envtest_apply_lists_test.go) checks
the stored fields and their owners after a conflict, dry run and transfer.
The [native tests](../pkg/client/fake/api_fake_apply_lists_test.blood) also cover
condition lists in `status`, ordinary writes and escaped keys.

Use `rules.merge_list_keys("spec.ports", ["port", "protocol"])?` for
composite keys and `rules.set_list("spec.regions")?` for scalar sets.
Each key column or set holds one type across existing and incoming values
in that list. Valid values are strings, signed 64-bit integers and booleans.
Only sets allow empty strings. Rows require every key and a unique key
combination. Existing rows keep their order and new rows append in request
order. A missing key fails even when the [pinned Go fake](../test/integration/fake_apply_collection_test.go)
can supply a default. Other lists are atomic. These rules are independent
of strategic merge patch rules and of live OpenAPI discovery.

With `apply: true`, add `return_managed_fields: true` on the same
`FakeResource` to expose `metadata.managedFields` in `Object.raw`.
Read responses, write results, watches and apply previews show `FieldsV1`
trees grouped by field manager, operation and status subresource. Named
ordinary writes record `Update` on changed fields. Supplying your own
managed fields cannot grant ownership. The [native tests](../pkg/client/fake/api_fake_managed_fields_test.blood)
and [Go comparison](../test/integration/fake_managed_fields_test.go) cover shared
owners, omission and force. The model omits timestamps, system fields and
unnamed writer entries. It does not distinguish scale managers.

To simulate a response on one fake session, use
`api.with_fake_interceptor<T>(check) { mut scoped => ... }?`. The callback
sees a validated `Operation` and the prepared body. Return `.Delegate`,
`.Reject { error }` or `.Reply(FakeReply { status: 200, body: raw })`.
Delegation continues to the next outer hook and then the tracker.
Synthetic replies must match the request's type and identity and supply
their own revision where required. No synthetic write changes the tracker
or notifies watchers. The [examples](../pkg/client/fake/api_fake_interceptor_test.blood)
cover nested scopes, page tokens, metadata and subresources. This API
requires an in-memory fake. Watch events use their own interceptor.

For strategic patches, set `strategic: .Some(schema.clone())` on
`FakeResource` using the matching [list policies](typed-client.md#merge-a-keyed-list).
The [fake implementation](../pkg/client/fake/api_fake_strategic.blood) applies
nested list edits, deletions, ordering, atomic replacements, `$retainKeys`
and primitive merges for strings, integers and booleans. A missing schema
returns 405. Unknown directives, ambiguous merge keys
and invalid orders return 422 without changing the store. The
[upstream tests](../test/integration/fake_strategic_test.go) cover concurrent
writes, conflicts, dry runs and status isolation.

A raw strategic patch can replace a keyed list with one unkeyed
`{"$patch":"replace"}` marker. For example, the following patch changes
only the environment of the `app` container. Leave out the `NEW` entry
to clear its environment.

```json
{"spec":{"containers":[{"name":"app","env":[{"$patch":"replace"},{"name":"NEW","value":"one"}]}]}}
```

An existing nested map such as `metadata.labels` accepts the same
directive alongside the new fields. If the nested map was absent, the
upstream fake drops that marked map. Use `{"$patch":"delete"}` on a nested
map to clear an existing map to `{}` or keep a missing map absent. The
[paired deletion tests](../test/integration/fake_strategic_directives_test.go)
combine this with a sibling row deletion, list reordering and a nested
replacement. The fake rejects delete markers with extra payload, replacing
and ordering or deleting on the same list, and protected identity edits. See the
[paired replacement tests](../test/integration/fake_strategic_replace_test.go)
and [native guard checks](../pkg/client/fake/api_fake_strategic_replace_test.blood).

Use [`ApiFake.watch`](../pkg/client/fake/api_fake_watch.blood) to observe future
writes by any client of this store. Supply the collection's API version,
kind and namespace. Empty namespace means all namespaces or a cluster
resource. The subscription starts empty and has no selectors or history.

```blood
let events = fake.watch(resource)?
defer controller_runtime.FakeWatch.close(move events)
let _ = api.execute(op, body)?
let notice = events.try_next()?
```

`next()?` waits for a detached `FakeWatchEvent` with `event_type` and
`object`. `try_next()?` returns `None` when empty. To consume from a
scoped task, pass `events.reader()` and call `events.stop()` from the
owner to wake it. Buffered events remain readable after stop. Cancelling
a pending read leaves the subscription open. A subscriber that falls
more than 100 events behind detaches and reports `WatchOverflow` after
draining its buffer. Other subscribers and writes continue.

### Supply watch events from a test

Set `FakeResource.watch_mode` to `.Provider` to replace delivery from
storage, or `.Combined` to receive both sources. The default `.Commits`
follows stored changes only. A [provider](../pkg/client/fake/api_fake_watch_source.blood)
can produce events without creating rows or updating the fake's revisions.

```blood
let events = fake.watch(resource)?
defer controller_runtime.FakeWatch.close(move events)
let source = fake.watch_source(events.subscription_id())?
source.send("ADDED", object_json)?
source.stop()
let notice = events.next()?
```

To drive another client's watch, forward `TrackerRequest.watch_id` from
the tracker callback to a task using a nonblocking send. The task calls
`tracker.watch_source(id)?` outside the callback. Use `watch_plural` and
the resource key to route the request. The source borrows the tracker.
Either end can stop the subscription. Use `source.wait_stopped()?` to
interrupt upstream work and join the task before closing the fake.
A valid send to a retired ID fails with `WatchClosed`.

ADDED, MODIFIED and DELETED require the matching kind, version,
namespace, name, UID and resource version. A BOOKMARK needs the type
and resource version. ERROR takes a v1 failure Status with a code from
400 through 599. After earlier events drain, a plain reader raises the
error once, then reaches EOF. An intercepted watch retains the failure.
The [native tests](../pkg/client/fake/api_fake_watch_source_test.blood)
and [upstream cases](../test/integration/fake_custom_watch_test.go)
cover independent streams, rejected opens, delivery and stop.

### Modify stored objects

[JSON Patch](../pkg/client/fake/api_fake_patch.blood) supports `add`, `remove`,
`replace`, `test`, `move` and `copy` on a named object or its status.
A failed operation rolls back the full patch. Invalid operations return
422 and stale revisions return 409. Array indices must be canonical
nonnegative integers. Removing the whole document is unsupported. Each
intermediate result is limited to 8 MiB.

Collection deletion accepts the same label and registered field filters
within a concrete scope. Finalizers keep a selected object pending deletion.
The upstream fake used in the test ignores field selectors on `DeleteAllOf`,
so the field-filtered comparison uses an indexed LIST followed by individual
deletes. Namespace and label cases use `DeleteAllOf` directly. For
ordinary root and status writes other than apply, a dry run checks request shape and leaves
the store unchanged. Like the upstream fake, it skips storage checks and
produces no admission preview.
Use a real test API for admission, dry-run validation and defaults outside the configured rules.

The [offline Greeting test](../examples/greeting/src/fake_test.blood) uses
two clients and the real reconciliation callback to check drift, conflict,
status, ownership and cleanup. `make test-fake` runs the same
[109 operations](../test/integration/offline_fake_test.go) against Blood and
upstream's Go fake client. Use `ApiScript` to inject a precise wire failure.
Use `make test-envtest` for admission, RBAC, defaulting, conversion and
real watch streams. Neither offline client simulates a garbage collector.
