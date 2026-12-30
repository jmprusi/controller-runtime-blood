# Runtime packages

The four manifests in this tree are separate Blood packages. The directory
layout follows the controller-runtime areas an operator author encounters.

| Blood dependency | Package | Purpose |
| --- | --- | --- |
| `ctrl` | [ctrl](ctrl/) | Cluster selection, direct client, manager and controller constructors |
| `mirror` | [runtime](package.blood) | The public `mirror.runtime` types, generic APIs and implementation |
| `mirror.workqueue` | [workqueue](workqueue/) | Independent queues, rate limiters, timers and metrics with no Kubernetes dependency |
| `mirror.envtest` | [envtest](envtest/) | Test-only client configuration, CRD installation and discovery checks |

The runtime depends on `mirror.workqueue` and the local HTTP, TLS and YAML
libraries. `ctrl` depends on `mirror`. `mirror.envtest` depends on `ctrl`
and `mirror`. Production controllers can leave out the test package.
Only the test launcher starts external tools.

## Where the implementation lives

The directories below share the `mirror.runtime` namespace and private
helpers. They stay in one package so caches, clients and managers can
exchange typed objects without exposing transport and cache internals.
Existing applications can keep their `mirror.runtime` calls.

| Area | Source |
| --- | --- |
| Manager startup, cluster connections and election | [manager](manager/) · [cluster](cluster/) · [leaderelection](leaderelection/) |
| Controllers, routing and reconciliation | [builder](builder/) · [controller](controller/) · [reconcile](reconcile/) |
| Owned children, conditions, finalizers and patches | [controllerutil](controller/controllerutil/) · [patch](client/patch/) |
| Objects, discovery, configuration and transport | [runtime](runtime/) · [client](client/) · [apiutil](client/apiutil/) · [config](client/config/) · [transport](client/transport/) |
| Typed operations, interceptors and test doubles | [typed](client/typed/) · [interceptor](client/interceptor/) · [fake](client/fake/) |
| Informers, watches and event routing | [cache](cache/) · [source](source/) · [handler](handler/) · [predicate](predicate/) |
| Webhook serving, admission and conversion | [webhook](webhook/) · [admission](webhook/admission/) |
| Diagnostics and Kubernetes Events | [healthz](healthz/) · [metrics](metrics/) · [log](log/) · [event](event/) |

For an offline application, use the development checkout's `make package`
and unpack the SDK. It includes the four packages and their pinned dependencies.
Copying just `pkg/` leaves the transport dependencies unresolved.
