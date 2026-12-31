# ctrl

Use `ctrl` to choose a cluster and register one or more reconcilers with
a manager. Applications normally depend on `ctrl` and `controller_runtime` with the
`.Fs` capability. The [manifest](package.blood) declares the dependency
on the [runtime](../).

## Choose a cluster

| Constructor | Inputs |
| --- | --- |
| `ctrl.Config.kubeconfig(selector)` | Explicit `controller_runtime.Kubeconfig` with a file path or a list of paths and an optional context |
| `ctrl.Config.bearer(endpoint, ca_file, token_file)?` | HTTPS URL and paths to the CA and bearer token |
| `ctrl.Config.in_cluster()?` | Kubernetes service environment and the Pod's mounted service account |

The [configuration](config.blood) is reusable. For direct reads and writes,
call `cluster.client()?` and close the returned client when finished.
Set `cluster.http2 = true` before constructing the client or registering
controllers to require HTTP/2.

## Register a controller

This excerpt configures a manager for an operator layer called `Notes`.
Use disposable credentials when testing.

```blood
let cluster = ctrl.Config.kubeconfig(controller_runtime.Kubeconfig { path: "lab.kubeconfig" })
let manager = ctrl.new_manager(ctrl.Options { cache_sync_timeout_ms: 10000 })?
let notes = controller_runtime.Resource { version: "lab.example/v1", kind: "Note", ns: "dev" }
let controller = cluster.controller(manager, notes, ctrl.ControllerOptions {
    name: "notes", labels: "managed=true", workers: 4, reconcile_timeout_ms: 3000,
})
controller.owns(controller_runtime.Resource { version: "v1", kind: "ConfigMap", ns: "dev" })
controller.complete(mut manager, controller_runtime.OperatorController {})?
provide { Notes } { controller_runtime.Manager.serve_operators(move manager, "0")? }
```

[Manager options](manager.blood) default to `.Watch` with shared informers.
Set `workers` and `reconcile_timeout_ms` to share defaults. For a specific
resource, set `group_kind_concurrency` using `ConfigMap` for a core kind
or `ReplicaSet.apps` for a grouped kind. In `ControllerOptions` a positive
value overrides the default. Zero inherits it. See [the precedence table](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/manager.md#set-worker-and-timeout-defaults).

Set `default_selectors` to a `controller_runtime.WatchSelectors` value
to filter shared cache traffic by label or field. Read about
[selector precedence](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/cache.md#set-manager-wide-cache-selectors)
before overriding individual kinds and namespaces.
Set `mode: .Once` to list, reconcile and exit. Watch-specific settings and
leader election are rejected in that mode. Each builder can be completed
only once. The [tests](config_test.blood) show both modes and their
validation rules.
