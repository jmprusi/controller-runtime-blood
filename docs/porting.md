# Port a Go operator to Blood

[Operator guides](README.md) · [Compatibility checklist](../COMPATIBILITY.md) · [SDK](SDK.md)

Start with one reconciliation path. Write down what enqueues it, which
reads must be live, what it may change and when it should try again.
Use the [Greeting operator](../examples/greeting/src/operator.blood) and
its [upstream Go comparison](../test/integration/upstream_greeting.go)
to follow the same decisions in both implementations.

## Choose the input to reconciliation

| What the existing controller needs | Blood entry point | Example |
| --- | --- | --- |
| A namespace and name, including when a final GET would return 404 | `Manager.requests()` with a `Requests` layer and `register_request` | [React to deleted keys](operators.md#reconcile-a-key-including-after-deletion) |
| The current object with its UID and resource version, including during finalization | `ctrl.new_manager` with `OperatorController` or `Manager.operators()` with `register_operator` | [MarkReady](../examples/minimal/src/main.blood) |
| A composite application key with its own deduplication and retry history | `TypedRequest<K>` and `TypedController` | [Project keys from a manager](operators.md#connect-typed-keys-to-a-manager) |

A finalizer runs while the object still exists and has a deletion timestamp.
A key callback can also run after it disappears. A later GET may find
a replacement under that name. Compare the observed UID before acting on
state retained from the previous object.

## Find the corresponding API

For an import-by-import guide, see [Find an upstream package](upstream-packages.md).

The names in the middle column belong to `controller_runtime` unless
another package is shown. `ctrl` handles setup. Import
`controller_runtime.workqueue` separately for queue implementations.

| Go operator code | Blood API | Porting detail |
| --- | --- | --- |
| `manager.New` and `mgr.Start` | `ctrl.new_manager` and `Manager.serve_operators` | Select a [cluster and mode](../pkg/ctrl/README.md) explicitly. Use `.Watch` for continuous reconciliation. |
| `builder.ControllerManagedBy(mgr).For(obj)` | `cluster.controller(manager, resource, options)` | Set a version, kind and namespace. [Complete the builder](builder.md) after configuring watches. |
| `Owns` or `Watches` | `builder.owns(child)` or `builder.watches(child, mapping)` | Choose ownership or a [field mapping](cache.md#map-changes-by-field-value) according to which events should wake the root. |
| `config.Controller.GroupKindConcurrency` | `ctrl.Options.group_kind_concurrency` | Set [worker and timeout defaults](manager.md#set-worker-and-timeout-defaults) before building the controllers. |
| `MaxConcurrentReconciles` | `Registration.workers` | Distinct keys can run concurrently. A busy key coalesces repeat offers. [Queue behavior](controllers.md#concurrent-request-queues) |
| `cache.ByObject.SyncPeriod` | `builder.watch_sync_period(child, ms)` | A [secondary watch period](manager.md#revisit-a-quiet-secondary-watch) applies to a single registration and watched kind. Set `Registration.sync_period_ms` separately for roots. |
| `DefaultLabelSelector` and `DefaultFieldSelector` | `ctrl.Options.default_selectors` | [Kind and namespace overrides](cache.md#set-manager-wide-cache-selectors) inherit each dimension independently. |
| `mgr.GetClient()` and `mgr.GetAPIReader()` | `CacheReader` and `ApiClient` | Choose each read explicitly. A [cache lookup](cache.md#read-the-shared-cache-from-a-reconciler) reflects the watched projection. `api.get_object` issues a live read and returns `.None` on an object miss. |
| `client.WithFieldOwner`, `client.WithFieldValidation`, `client.NewDryRunClient` and interceptor functions | `manager.configure_client` | Apply [worker defaults](manager.md#configure-a-controllers-worker-clients) to one registration. These leave watch and election credentials alone. |
| Provide another `client.Client` to a reconciler | `manager.attach_client` and `api.attached_client` | [Give one controller a pool](manager.md#attach-an-application-owned-client) for direct reads and writes. Use `manager.link_cluster` if the destination must drive a watch. |
| `rest.Config.WarningHandlerWithContext` | `manager.api_warnings` or `api.with_warnings` | Receive [manager warnings](client.md#receive-manager-warnings) or [a single client's warnings](client.md#read-kubernetes-api-warnings) in a bounded inbox. |
| Typed object or `unstructured.Unstructured` | `TypedResource<T>` or `Unstructured` | Keep the [original observation](typed-client.md) for conditional writes. Avoid replacing a document with only the fields you decoded. |
| Finalizer changes and deletion preconditions | `api.set_finalizer` and `api.delete_observed` | After a write, use a fresh revision before issuing another guarded write. [Finalizers](operators.md#coordinate-several-finalizers) |
| `Status().Patch` or status apply | `api.patch_status` or `api.apply_status` | Check `api.require_status(root)` when the controller depends on the status subresource. |
| `reconcile.Result{RequeueAfter: delay}` | `ReconcileResult { requeue_after_ms: 500 }` for half a second | Return an error for a failed attempt. Use `Error.terminal` to retire the attempt until another event. [Scheduling](controllers.md#workers-and-retries) |
| `reconcile.Result{Priority: new(10), Requeue: true}` | `ReconcileResult { priority: .Some(10), requeue: true }` | On error use `Error.retry_priority`. Omit the override to inherit the current priority. [Scheduling](controllers.md#change-priority-on-requeue) |
| `admission.Webhook` and its decoder | `AdmissionTarget.decode` | Match the submitted [kind, resource and subresource](webhooks.md#match-an-admission-subresource) before applying policy. |
| `authentication.Webhook` | `token_review` inside `WebhookHTTP.review` | [Register a POST handler](webhooks.md#review-bearer-tokens) and supply your credential verifier. |
| `fake.NewClientBuilder` and `envtest.Environment` | `ApiFake` and `controller_runtime.envtest` | Use the [fake](fake.md) for offline state transitions and a [disposable API server](envtest.md) for admission, RBAC and server behavior. |

## Check one full lifecycle

In the [Greeting setup](../examples/greeting/src/main.blood), a ConfigMap
event maps to a Greeting with the same name. An ownership-only watch
would miss the deletion of a foreign ConfigMap that had blocked creation.
The operator watches by name and checks the live child's controller before
writing. The watch grants no permission to adopt the child.

1. Create a root and check the finalizer, dependent owner UID and Ready condition.
2. Run again without changing inputs. Expect no write.
3. Edit the dependent and confirm that the right root runs. Repeat with
   a foreign child and check that it survives.
4. Force a conflict and check that the retry uses a fresh observation.
5. Delete and recreate the root under the same name. Delayed cleanup
   for the old UID must leave the new object intact.

Start with `make test-offline` for the Blood example. Use `make test-greeting`
for the comparison harness and `make test-envtest` for the local API suite.
The [verification guide](testing.md) separates shared host behavior from
upstream checks. Read the [open items](../COMPATIBILITY.md) before relying
on a particular transport, cache or webhook feature.
