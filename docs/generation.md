# Generate a binding from a CRD

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Generate bindings for built-in resources](#generate-bindings-for-built-in-resources)
- [Submit an access review or binding](#submit-an-access-review-or-binding)
- [Submit an action on a named parent](#submit-an-action-on-a-named-parent)
- [Update a named subresource](#update-a-named-subresource)
- [Generate partial apply configurations](#generate-partial-apply-configurations)

The [Blood generator](../cmd/crdgen/src/) reads local YAML and JSON and
emits one `apiextensions.k8s.io/v1` binding per invocation. It only needs
the CRD and the Blood toolchain. Try it on the example, then compare the result
with the [checked-in binding](../examples/greeting/src/greeting_v1.blood).

```sh
make crdgen
.build/crdgen examples/greeting/greeting.yaml --package=greeting > .build/greeting_v1.blood
cmp .build/greeting_v1.blood examples/greeting/src/greeting_v1.blood
make test-crdgen
```

Use `--package=YOUR_NAMESPACE` for the Blood source namespace. By default
the generator selects the storage version and requires it to be served.
Use `--version=v1beta1` to select another served version. Add an uppercase
`--prefix=Team` if two groups share the same kind and version.

For a manifest bundle, pass the exact CRD name. The generator reads YAML
streams, `v1/List` and `apiextensions.k8s.io/v1/CustomResourceDefinitionList`,
including typed items without their own `apiVersion` and `kind`. It looks
only at manifest roots and list items, ignoring unrelated resources. A
single CRD is selected automatically. More than one requires `--crd`.
Duplicate definitions, a missing match or a mismatch between the name
and `spec.names.plural` plus `spec.group` stop generation before output.

```sh
.build/crdgen bundle.yaml --package=greeting --crd=greetings.lab.example --version=v1
```

```blood
let binding = greeting_v1("dev")?
let .Some(item) = api.get_typed(binding, "hello")? else { return }
let message = item.value.spec.message
let raw = item.observed.raw
```

The binding supplies `resource()` for registration and the schema's list
kind is available as `GREETING_V1_LIST_KIND`. A cluster-scoped factory
takes no namespace. The [consumer tests](../cmd/crdgen/testdata/)
compile multiple versions and decode nested maps, arrays, optional
fields and large numbers in a fresh exported project.

| Schema | Generated field |
| --- | --- |
| String, boolean, integer | `str`, `bool`, `i64` or `i32` for `format: int32` |
| Number | `std.json.Number` with the original numeric token |
| Declared object, typed map, array | Nested struct, `Map<str, T>`, `Vec<T>` |
| Optional or nullable | `Option<T>`. Missing and null both decode as `None` |
| Int-or-string, embedded resource, preserved unknown fields | `std.json.Value` |

These are [typed views](typed-client.md#read-typed-fields-and-retain-the-original-object).
The generator also honors `spec.names.listKind`. Use
`binding.with_list_kind("Inventory")?` for a handwritten binding with a
nonstandard collection kind. The observed object carries identity and
metadata. The API server handles
validation constraints, defaults and conversion. Code generation rejects
ambiguous names, duplicate keys, aliases, schema references and unsupported
shapes. It accepts portable ASCII property names with letters, digits,
underscores, hyphens, dots, slashes or colons. The whole input, including
unselected manifests, has an 8 MiB limit.

## Generate bindings for built-in resources

Use a Kubernetes OpenAPI 3.0 document for one group and version. Supply
a local file or fetch it with the native client. Point `config` at a
kubeconfig you trust. Both the client and the generator limit each
uncompressed document to 8 MiB.

```sh
make controller-lab crdgen
config=/path/to/operator.yaml
.build/controller-lab client kubeconfig openapi apps/v1 --kubeconfig="$config" > apps-v1.json
.build/controller-lab client kubeconfig openapi v1 --kubeconfig="$config" > core-v1.json
.build/crdgen apps-v1.json --package=workloads --openapi=apps/v1,Deployment \
  --apply-configurations > workload.blood
.build/crdgen core-v1.json --package=workloads --openapi=v1,ConfigMap \
  --apply-configurations > settings.blood
```

From a Blood application, `api.openapi_v3("apps/v1")?` returns the exact
JSON document. The client requests `/openapi/v3/apis/apps/v1` directly.
Core `v1` uses `/openapi/v3/api/v1`. The client checks the version,
`paths`, `components.schemas` and nested key uniqueness. The
[live comparison](../test/integration/envtest_openapi_client_test.go) checks the
bytes against client-go and feeds the same documents to `crdgen`.

Use `deployment_v1("dev")?` and `config_map_v1("dev")?` with the same
typed client as generated CRDs. The generator pairs single-object and
collection GET paths with their response schemas to determine the resource,
scope and list kind. Typed status apply requires a matching status PATCH.
Use `--prefix=Team` to disambiguate names. The `--crd`, `--version` and
`--fake-resource` flags apply only to CRD input.

Repeated local references share generated types. The generator follows
`#/components/schemas/NAME` references directly or inside a single-entry
`allOf`. It never fetches other documents. Recursive edges, opaque objects
and unions such as IntOrString and Quantity retain their JSON values.
The API server still validates, converts and defaults the object.

The [standalone example](../cmd/crdgen/testdata/workload_program.blood.in)
applies a ConfigMap and a zero-replica Deployment. It checks an empty
map value and the server's rollout and image pull defaults. `make test-builtins`
also [discovers and type-checks bindings](../test/integration/envtest_generated_builtins_test.go)
for every top-level built-in resource in the local test server.
Kubernetes 1.37.0 served **65 listable resources and 7 create-only
actions** in our test. The count varies with API versions and enabled
resources. The same run type-checked 39 revision-bearing and 3 create-only
named JSON subresources. This checks generated types. Live tests exercise
a subset of ordinary resources, all seven top-level actions, the three
named actions, and Deployment scale and status.

## Submit an access review or binding

For a create-only route, omit `--apply-configurations`. The same generator
reads the POST contract and emits separate request and response types.

```sh
.build/controller-lab client kubeconfig openapi authorization.k8s.io/v1 \
  --kubeconfig="$config" > access-v1.json
.build/crdgen access-v1.json --package=workloads \
  --openapi=authorization.k8s.io/v1,SelfSubjectAccessReview > permission.blood
```

```blood
let attr = SelfSubjectAccessReviewV1ResourceAttributes {
    verb: .Some("get"), resource: .Some("configmaps"), namespace_field: .Some("dev"),
}
let request = SelfSubjectAccessReviewV1Request {
    spec: SelfSubjectAccessReviewV1Spec { resource_attributes: .Some(move attr) },
}
let review = api.submit_typed(self_subject_access_review_v1()?, request,
    controller_runtime.ActionOptions { field_validation: "Strict" })?
let allowed = review.status.allowed
```

[TypedAction](../pkg/client/typed/typed_action.blood) verifies the collection,
scope and create-only verbs in discovery. A negative decision is still a
successful review. The return value projects the decision without requiring
a name, UID, revision or echo of the original request. `ActionOptions`
supports field management, field validation and server-side dry run. For
a core Binding, set `name` to the Pod name and pass its namespace to
`binding_v1(ns)?`. Kubernetes returns a `v1.Status` acknowledgement.

The [complete consumer](../cmd/crdgen/testdata/action_program.blood.in)
and [live Go comparison](../test/integration/envtest_generated_actions_test.go)
check caller identity, invalid credentials, positive and negative access
decisions, namespace rules and a real Pod binding. They verify the same
eight successful POST requests with scoped service account credentials.

## Submit an action on a named parent

Specify the parent version, kind and subresource in the OpenAPI selector.
All three create-only subresources in the test server use the core v1
document, including the ones with a different request group.

```sh
.build/crdgen core-v1.json --package=workloads --openapi=v1,Pod,binding > pod_binding.blood
.build/crdgen core-v1.json --package=workloads --openapi=v1,Pod,eviction > pod_eviction.blood
.build/crdgen core-v1.json --package=workloads --openapi=v1,ServiceAccount,token > account_token.blood
```

```blood
let eviction = PodEvictionV1Request {}
let preview = api.submit_typed(pod_eviction_v1("dev")?, eviction,
    controller_runtime.ActionOptions { name: "worker", dry_run: true })?
```

Set `ActionOptions.name` to the parent name. Discovery verifies the
collection, scope, create verb and body type before the POST. Both Pod
actions return `v1.Status`. An unsuccessful acknowledgement fails the
operation. The ServiceAccount action returns `authentication.k8s.io/v1`
TokenRequest status. Treat that payload as a secret. The [example](../cmd/crdgen/testdata/subactions_program.blood.in)
checks presence and expiry without printing the token. The [live test](../test/integration/envtest_generated_subactions_test.go)
also checks the bound node, eviction and dry-run behavior against Go.

## Update a named subresource

Generate scale and status models from the Deployment OpenAPI document.

```sh
.build/crdgen apps-v1.json --package=workloads --openapi=apps/v1,Deployment,scale \
  --apply-configurations > scale.blood
.build/crdgen apps-v1.json --package=workloads --openapi=apps/v1,Deployment,status \
  --apply-configurations > status.blood
```

The binding checks the parent route and discovery verbs. A scale response
has its own `autoscaling/v1` type. Keep the revision from the read and pass
an edited copy to the update. A missing parent and a no-op are represented
by `.None` on the respective operations.

```blood
let item = api.get_subresource_typed(deployment_scale_v1("dev")?, "demo")? ??
    fail controller_runtime.Error { message: "missing deployment" }
let desired = item.value.clone()
desired.spec = .Some(DeploymentScaleV1Spec { replicas: .Some(4) })
let preview = api.update_subresource_typed(item, desired, controller_runtime.UpdateOptions { dry_run: true })?
```

A PUT preserves original fields outside the typed edit. Use
`merge_subresource_typed` for a merge and `apply_subresource_typed` for a
sparse manager-owned configuration where supported. The client returns
a stale revision conflict to the caller. Re-read before retrying.
Same-kind write-only routes can start with `binding.observe_parent(move obj)?`.
The generated inventory includes Pod resize and ephemeral containers,
Namespace finalize and certificate request approval. See the [complete
consumer](../cmd/crdgen/testdata/subobjects_program.blood.in) and [live
comparison](../test/integration/envtest_generated_subobjects_test.go).

## Generate partial apply configurations

Add `--apply-configurations` to generate intent types alongside the read
types. Add `--fake-resource` for a matching offline registration. The flags
work independently. Without them the generated binding stays unchanged.

```sh
make crdgen
.build/crdgen examples/greeting/greeting.yaml --package=bloodclient \
  --apply-configurations --fake-resource > .build/greeting-model.blood
```

Every field of a generated intent defaults to `.None`, even when it is
required on a complete object. Set `.Some(value)` to send a field, including
an explicit zero, false, empty string or empty collection. Omit a field to
leave it out of this manager's intent. An omission can relinquish a field
the same manager previously owned. The API server validates the merged
result. A partial create can still fail if a required value is missing.

```blood
let binding = greeting_v1("dev")?
let desired = GreetingV1Apply { spec: .Some(GreetingV1ApplySpec { message: .Some("written") }) }
let item = api.apply_typed(binding, "sample", desired,
    controller_runtime.ApplyOptions { field_manager: "writer" })?
let status = GreetingV1ApplyStatus { ready: .Some(false), reason: .Some("Waiting") }
let saved = api.apply_typed_status(item, status,
    controller_runtime.ApplyOptions { field_manager: "observer" })?
```

`ApplyMetadata` accepts labels and annotations. The binding and name supply
the object's identity. For a structured `status` with a declared status
subresource, the generator emits a separate configuration. The
[typed client](../pkg/client/typed/typed_apply.blood) uses the observation's revision
as a precondition. A stale status write fails even when forced. See the
[complete example](../test/bloodclient/src/generated_apply.blood)
and the [six-request comparison](../test/integration/envtest_generated_apply_test.go).

Use `controller_runtime.ApiFake.new([greeting_v1_fake_resource()?])?` for
the generated fake. It registers the declared scope, plural, list kind,
status endpoint and apply ownership, including the condition list's `type`
key. [EndpointPool](../cmd/crdgen/testdata/endpoint-pool.yaml) demonstrates
a port list keyed by both protocol and number, plus a set of regions. The
[same Blood handler](../test/bloodclient/src/generated_collections.blood)
uses both the generated fake and a real API client. The
[comparison](../test/integration/envtest_generated_collections_test.go) checks the
stored values and field owners after each write. The generator rejects
list policies the fake cannot represent, including nullable keys, optional
keys and sets of objects. It also rejects defaults on list keys or set
members. The [WorkPlan CRD](../cmd/crdgen/testdata/work-plan.yaml) shows how
`--fake-resource` turns spec defaults into [offline rules](fake.md#default-fields-in-an-offline-crd).
The [four-write comparison](../test/integration/envtest_generated_defaults_test.go)
checks defaulting and field ownership on the generated fake, the live Blood
client and upstream Go.
