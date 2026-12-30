# Build an operator with the Blood SDK

The SDK is an editable Blood 0.0.25 workspace. It includes a small application,
the runtime, the optional operator and test packages, and local copies of the
HTTP, TLS, YAML and protobuf dependencies. You need the matching compiler, its standard
library and Clang 16 or newer. Building from the extracted archive needs
neither Go nor network access.

## Try it offline

From a source checkout, run `make package`. If you already have the archive,
skip the build step and use the checksums shipped alongside it. On macOS,
`shasum -a 256 -c SHA256SUMS` also works.

```sh
# From the directory containing both archives and SHA256SUMS
sha256sum -c SHA256SUMS
tar -xzf controller-runtime-blood-sdk.tar.gz
cd controller-runtime-blood-sdk/app
export BLOOD_OFFLINE=1
blood check
blood test -k "minimal controller"
blood build -o ../minimal
```

Use the absolute path to the checkout's `.tools/blood/blood` if the compiler
is outside your PATH. The offline test simulates discovery and a single
optimistic PATCH, then delivers an up-to-date object and a deleting object. It will
fail on an extra write. The binary requires an explicit cluster and namespace.

## Change the controller

Start in `app/src/main.blood`. `ctrl.Config` selects a cluster, `ctrl.new_manager`
sets the run mode, and `cluster.controller` gives you the normal runtime builder.
Change the selected resource and the `Operator.reconcile` body together, then
update `app/src/main_test.blood`. For a long-running controller use `.Watch`.
The included command uses `.Once` until you pass `--watch`.

Keep the local library paths in `workspace.blood`. To add a second program,
add its directory to `members` and put a `package.blood` beside its `src/`.

```blood
Package {
    name: "notifier",
    entry: "notifier.main",
    caps: [.Env, .Stdio, .Net, .Clock, .Random, .Fs, .Scheduler, .Process],
    deps: [Dep { name: "ctrl", caps: [.Fs] }, Dep { name: "controller_runtime", caps: [.Fs] }],
}
```

Use `namespace notifier` in the new source file. Each dependency names a
workspace member. The runtime package and its namespace share the name
`controller_runtime`. Applications that use a custom work queue can add
`Dep { name: "controller_runtime.workqueue", caps: [] }`. Test programs that run under
the Blood launcher can add `Dep { name: "controller_runtime.envtest", caps: [.Fs] }`.
The runtime already includes the `controller_runtime.protobuf` package.
Use `ctrl.Config.protobuf` for reads and watches or `ctrl.Config.protobuf_writes`
for creates and updates. Only programs calling the codec directly need an
extra `Dep { name: "controller_runtime.protobuf", caps: [] }`.

The launcher, generator, control-plane assets and Go harness belong to the
development checkout.

## Scope

Use disposable credentials. The pinned TLS library is pre-alpha and
unaudited. The example changes only labelled ConfigMaps in the chosen
namespace. Review `app/README.md` before connecting it to a cluster.
The source archive includes `COMPATIBILITY.md` and benchmark reports.
The project uses the Apache License 2.0. Keep `LICENSE`,
`THIRD_PARTY_NOTICES.md` and the dependency licenses with distributions.

## Upgrade an existing operator

The package rename changes Blood source and manifests. Update the dependencies
in `package.blood` and the qualified symbols in your application together.

| Previous use | Current use |
| --- | --- |
| `Dep { name: "mirror", caps: [.Fs] }` | `Dep { name: "controller_runtime", caps: [.Fs] }` |
| `mirror.runtime.ApiClient` | `controller_runtime.ApiClient` |
| `mirror.workqueue` | `controller_runtime.workqueue` |
| `mirror.envtest` | `controller_runtime.envtest` |

The `ctrl` package keeps its name. Rebuild generated bindings with the
updated `crdgen`, or apply the same namespace changes to their source.
Fresh operator exports keep the runtime under `pkg/`. Existing workspaces
can keep their directory names if the paths in `workspace.blood` still match.
Preserve existing Kubernetes labels, finalizers, Lease IDs and metric names.
