# Read typed fields and retain the original object

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Edit a typed projection](#edit-a-typed-projection)
- [Replace a typed object or status](#replace-a-typed-object-or-status)
- [Merge a keyed list](#merge-a-keyed-list)
- [Register types and convert between versions](#register-types-and-convert-between-versions)

Declare the part of the JSON your controller needs. The
[Greeting callback](../examples/greeting/src/operator.blood) reads the message
while keeping all other fields available for checks and optimistic writes.

```blood
@derive(std.Json)
priv struct Data { message: str }

@derive(std.Json)
priv struct GreetingInput { spec: Data }

priv fn message(root: controller_runtime.Object) -> str from {}
    fails { controller_runtime.Error, std.json.Bad } {
    let target = controller_runtime.Resource { version: "lab.example/v1", kind: "Greeting", ns: "dev" }
    let kind = target.typed<GreetingInput>()?
    let input = kind.decode(root)?
    input.spec.message
}
```

Use `kind.observe(move root)?` to keep `value` and `observed` together.
The [binding](../pkg/client/typed/typed_resource.blood) checks the resource type,
scope, name, UID and revision. It rejects duplicate JSON members, partial
metadata and incompatible fields. A LIST item can inherit its kind and
version from the collection. Editing a decoded value leaves the raw
observation unchanged. Use it as the base for a patch. Replacing an
entire object with a partial view would discard fields.

| Operation | Blood API |
| --- | --- |
| Create and decode the admitted object | `api.create_typed(kind, name, desired, options)?` |
| Read by key | `api.get_typed(kind, name)?` or `reader.get_typed(kind, name)?` |
| Read one page | `api.list_typed_page(kind, options)?` returns items, a revision and a continuation |
| Read a complete snapshot | `api.list_typed(kind, options)?` fails the whole result on a decoding error |
| Query a cache | `reader.list_typed(kind, query)?` uses registered feeds and indexes |
| Open a [typed stream](../pkg/client/typed/typed_watch.blood) | `controller_runtime.ApiClient.watch_typed(move api, kind, query)?` |

[Typed create](../pkg/client/typed/typed_create.blood) takes a projection such as
`GreetingInput`. It supplies the type and scope from the binding. Use an
explicit name or pass an empty name and set `CreateOptions.generate_name`
to a prefix of up to 58 bytes. The latter leaves room for a generated suffix.
The options also accept `field_manager`, `field_validation` and `dry_run`.
Matching identity fields, labels, annotations, finalizers and owner references
can be included in the projection. Server-owned metadata and status are
rejected before discovery. A successful call returns a `TypedObject` with
the complete server reply and the fields represented by the projection.
A dry-run response without a revision cannot authorize a later write.
Check an ambiguous transport failure before attempting another create,
especially with generated names. The client never replays the POST.
The [live test](../test/integration/envtest_typed_create_test.go) exercises named
and generated creates with a create-only service account.

For live lists and watches, use `ns: "*"` for all namespaces and `ns: ""`
for cluster-scoped resources. A selected set such as `dev+staging` is
available to cache queries. Use one concrete scope for GET. A typed
watch takes a `WatchQuery`, including `send_initial_events`. Defer
`controller_runtime.TypedWatch.close(move stream)` after opening it.
`stream.next()?` yields an optional `Added`, `Modified` or `Deleted` item,
or a `Bookmark` with `resource_version` and `initial_end`. The
[offline tests](../examples/greeting/src/typed_resource_test.blood) show
the full lifecycle. These projections use `std.Json`. They do not
perform API version conversion or schema defaulting.

## Edit a typed projection

A callback can edit a typed value without having to reconstruct the full
resource. For example, with the generated Greeting binding in scope, the
following code changes one field at the revision returned by GET.

```blood
let binding = greeting_v1("dev")?
let .Some(item) = api.get_typed(binding, "hello")? else { return }
item.value.spec.message = "Updated by the operator"
let changed = api.merge_typed(binding, item.observed, item.value)?
```

[`merge_typed`](../pkg/client/typed/typed_merge.blood) decodes the original
observation with the same binding and compares the two typed values.
Unchanged values return `false` without discovery or a write. A change
sends one merge patch with the observed `metadata.resourceVersion` and
returns `true` on success. A stale revision yields a conflict. Read the
new object and recompute the edit.

Fields outside the projection survive. Deleting a complete subtree or
changing an array requires the binding to represent **all** of its old
contents. For example, a view that models container names and images can
scale a Deployment. If the containers also include environment variables,
editing an image through that view would replace the whole list and lose
those variables. The helper rejects that edit before sending a request.
Use the full list or a more specific patch in that case.

Only labels and annotations may change inside metadata. Status, type
and identity are protected. Use the same version as the raw observation
when writing a converted object. A typed value has already been decoded,
so validate untrusted JSON before turning it into the desired value.

For a status change, pass the whole typed value to
`api.merge_status_typed(binding, item.observed, item.value)?`. It sends
only the changed fields under `status` and the revision to `/status`.
It can initialize a missing or null status. It rejects a simultaneous
spec or metadata change and removal of the entire status. Re-read the
object between a spec update and a status update to use the new revision.
The [generated binding example](../examples/greeting/src/typed_resource_test.blood)
exercises both calls offline.

The [shared cases](../test/reference/typed_contract_test.go) inspect every
request. The [live Deployment test](../test/integration/envtest_typed_merge_test.go)
uses a service account with PATCH permission on one named Deployment
and its status subresource.
Another writer changes its container environment between observation and
write. The test checks the conflict, fresh edit and retained fields
against upstream `client.MergeFromWithOptions` with optimistic locking.

## Replace a typed object or status

Use `update_typed` for a revision-guarded PUT. Start with a complete,
unmodified server observation. A filtered, redacted or stripped cache
entry can omit fields the server will delete during replacement.
Use a patch when only a partial observation is available.

```blood
let binding = greeting_v1("dev")?
let .Some(item) = api.get_typed(binding, "sample")? else { return }
item.value.spec.message = "new message"
let options = controller_runtime.UpdateOptions { field_manager: "writer", field_validation: "Strict" }
let .Some(saved) = api.update_typed(binding, item.observed, item.value, options)? else { return }
```

The client overlays the typed changes on the observed JSON. Fields outside
the projection, including metadata, survive. Changing metadata or status in
a parent PUT is rejected. Use `update_status_typed` with the whole typed
value and the **latest** observation for a status-only PUT. A 409 requires
a fresh observation. No edit skips the request and returns `.None`.
Set `dry_run: true` for a server preview. The in-memory fake follows
upstream fake behavior and returns no object for a dry run.

The [generated client example](../test/bloodclient/src/typed_update.blood)
chains the returned revisions. Its [live test](../test/integration/envtest_typed_update_test.go)
checks two stale writes, dry run and preservation of fields the model omits,
using a service account restricted to create and update.

## Merge a keyed list

Use [strategic merge](../pkg/client/patch/strategic_merge.blood) on a built-in
resource that supports it. Start with the **complete** observed JSON
and edit a copy. Omitted fields can be deleted. Keep identity, revision,
status and system metadata unchanged. Only labels and annotations are
editable within `metadata`.

The client can [read patch policies](../pkg/client/patch/strategic_openapi.blood)
for a built-in type from the API server's OpenAPI v3 document.

```blood
let schema = api.strategic_schema("apps/v1", "Deployment")?
let changed = api.strategic_merge_from(observed, desired_json, schema, true)?
```

Keep the returned schema to reuse it across edits. Loading it performs
one authenticated GET at `/openapi/v3/apis/apps/v1` for this example,
or `/openapi/v3/api/v1` for core types. For a saved document use
`controller_runtime.StrategicSchema.from_openapi_v3(version, kind, json)?`.
The loader matches the group, version and kind, follows local component
references and reads the strategic patch extensions for keyed lists.
Ordinary arrays are replaced. Structural list metadata alone does not
make an array mergeable. The loader recognizes `retainKeys` on objects
and keyed rows, and merges of strings, integers or booleans. It never follows external
references. An unsupported policy may be preserved unchanged. Editing
that field fails locally.

Alternatively, supply the specific policies your controller needs.

```blood
let schema = controller_runtime.StrategicSchema.new("apps/v1", "Deployment")?
schema.retain_keys("spec.strategy")?
schema.merge_list("spec.template.spec.containers", "name")?
schema.merge_list("spec.template.spec.containers.env", "name")?
schema.replace_list("spec.template.spec.containers.args")?
let changed = api.strategic_merge_from(observed, desired_json, schema, true)?
```

Match the API server's schema. List paths descend through each parent
row without array indexes. Keyed rows can be added, changed, removed
and reordered. Keys must be unique nonempty strings or exact integers
of the same kind. Declare atomic lists with `replace_list` to replace
them in full. An edit to an existing list without a policy fails.
Kubernetes CRDs generally require another patch type.

Use `schema.retain_keys("spec.strategy")?` to declare Kubernetes'
`$retainKeys` strategy on a map. A changed map includes its desired
field names so Kubernetes clears omitted keys, even when the current
object has changed. This allows switching a Deployment to `Recreate`
without retaining its `rollingUpdate` settings. For keyed rows such as
Pod volumes, first call `merge_list("spec.volumes", "name")?`, then
`retain_keys("spec.volumes")?`. To merge a list of unique strings use
`merge_strings("spec.podCIDRs")?` on a Node schema. Additions, deletions
and order are independent. See the [Go comparison](../test/integration/strategic_directives_test.go)
for all three cases.

Use `merge_integers("spec.ids")?` or `merge_booleans("spec.flags")?` if
the schema declares these primitive lists mergeable. Each list must hold
unique values of the declared type. Integers must use canonical signed
64-bit decimal notation. Blood preserves the requested order even in the [upstream edge case](../test/integration/strategic_primitive_test.go)
where reordering to lexical order alone yields an empty patch.

Use `merge_numbers("spec.weights")?` for an OpenAPI `number` list with
a merge strategy. Use either signed 64-bit integers or fractional numbers
consistently across the live value, the edit and the patch. Equivalent
fractions such as `0.10` and `1e-1` identify the same item. The
[upstream tests](../test/integration/strategic_numbers_test.go) show why Blood
rejects mixed lists, integral float tokens such as `1.0` and inputs that
would lose decimal precision when written back through a binary64 value.
[Native tests](../pkg/client/patch/strategic_numbers_test.blood) exercise these
checks in the direct client and fake.

Pass `true` for optimistic locking. A stale revision yields a conflict.
Read again and recompute the edit. The helper sends at most one PATCH
and returns `false` without sending anything on a no-op. Use
`schema.patch(observed, desired_json, true)?` to inspect the generated
document, which includes the revision even for a no-op.

The [live Deployment test](../test/integration/envtest_strategic_merge_test.go)
compares the JSON patch body and the resulting object with upstream
`client.StrategicMergeFrom`. An unlocked edit preserves another writer's
environment value, changed sidecar image and newly injected container.
The [offline cases](../test/integration/strategic_merge_test.go) also cover
numeric merge keys and reordering nested lists.

## Register types and convert between versions

A [Scheme](../pkg/client/apiutil/scheme.blood) groups resource versions by API group
and kind. One version acts as the hub. Each additional version supplies
two functions, one to convert to the hub and one to convert back. This
keeps the number of functions linear as the CRD gains versions.

The [Greeting registry](../examples/greeting/src/scheme.blood) uses the
generated `greeting_v1_type()` descriptor. Each descriptor records the
API version, kind, list kind and namespace scope. Use `scheme.register_hub`
first, then `scheme.register_spoke` for each additional version. Both
accept an optional validator for that version. Each transformation
receives a `ConversionItem` with the full source JSON, source version and
target version. The registry updates `apiVersion`, checks the intermediate
hub, and rejects changes to kind or metadata.

```blood
let scheme = greeting_scheme()?
let binding = scheme.typed<GreetingV1>("lab.example/v1", "Greeting", "dev")?
let item = scheme.observe(binding, move observed_beta)?
let message = item.value.spec.message
// item.observed is the original beta object and revision.
```

`scheme.convert(raw, target)?` returns a converted JSON document.
`scheme.set_default(version, kind, callback)?` registers defaults for one
version. Apply them explicitly with `scheme.default_object(raw)?` when
decoding an unpersisted input. The last registration for that version
wins. Conversion never supplies missing defaults. The Go methods are
`RegisterHub`, `RegisterSpoke`, `SetDefault`, `DefaultObject` and `Convert`.

Use `scheme.conversion_review(body, hub_version, kind)?` to convert an
entire Kubernetes batch in order. A failure at either conversion step
fails the whole batch. Simple version pairs can also use the direct
`conversion_review` callback.
