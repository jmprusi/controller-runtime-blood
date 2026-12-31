# Runtime packages

`controller_runtime` implements Kubernetes controller-runtime in Blood.
Choose `ctrl` for cluster and manager setup, then use `controller_runtime`
types in your reconciler. Additional packages provide independent queues,
the Kubernetes wire codec and test fixtures.

| Blood dependency | Package | Purpose |
| --- | --- | --- |
| `ctrl` | [ctrl](ctrl/) | Cluster selection, direct client, manager and controller constructors |
| `controller_runtime` | [runtime](package.blood) | Kubernetes clients, caches, controllers, reconciliation, webhooks and manager lifecycle |
| `controller_runtime.workqueue` | [workqueue](workqueue/) | Independent queues, rate limiters, timers and metrics with no Kubernetes dependency |
| `controller_runtime.protobuf` | [protobuf](protobuf/) | Native Kubernetes protobuf codec for objects, lists and watch frames |
| `controller_runtime.envtest` | [envtest](envtest/) | Disposable test users, attached environments, CRDs, admission and conversion fixtures |

The runtime depends on `controller_runtime.workqueue`, `controller_runtime.protobuf`
and the local HTTP, TLS and YAML libraries. `ctrl` depends on `controller_runtime`. `controller_runtime.envtest` depends on `ctrl`
and `controller_runtime`. Production controllers can leave out the test package.
Only the test launcher starts external tools.

## Where the implementation lives

The directories below share the `controller_runtime` namespace and private
helpers. They stay in one package so caches, clients and managers can
exchange typed objects without exposing transport and cache internals.
The [SDK migration guide](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/SDK.md#upgrade-an-existing-operator)
lists the source changes required for older applications.

| Area | Source |
| --- | --- |
| Manager startup, cluster connections and election | [manager](manager/) · [cluster](cluster/) · [leaderelection](leaderelection/) |
| Controllers, routing and reconciliation | [builder](builder/) · [controller](controller/) · [reconcile](reconcile/) |
| Owned children, conditions, finalizers and patches | [controllerutil](controller/controllerutil/) · [patch](client/patch/) |
| Objects, discovery, configuration and transport | [runtime](runtime/) · [client](client/) · [apiutil](client/apiutil/) · [config](client/config/) · [transport](client/transport/) |
| Typed operations, interceptors and test doubles | [typed](client/typed/) · [interceptor](client/interceptor/) · [fake](client/fake/) |
| Informers, watches and event routing | [cache](cache/) · [source](source/) · [handler](handler/) · [predicate](predicate/) |
| Webhook serving, admission, authentication and conversion | [webhook](webhook/) · [certwatcher](certwatcher/) · [admission](webhook/admission/) · [authentication](webhook/authentication/) |
| Diagnostics and Kubernetes Events | [healthz](healthz/) · [metrics](metrics/) · [log](log/) · [event](event/) |

For an offline application, use the development checkout's `make package`
and unpack the SDK. It includes the five packages and their pinned dependencies.
Copying just `pkg/` leaves the transport dependencies unresolved.
