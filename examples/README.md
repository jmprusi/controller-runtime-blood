# Blood operator examples

Start with [minimal](minimal/) for a single resource or [Greeting](greeting/)
for an operator over a custom resource. Run `make examples` from the repository
root to build all six applications. No Go installation is required.

| Example | What to look for | Build |
| --- | --- | --- |
| [Minimal](minimal/src/main.blood) | Set an annotation on selected ConfigMaps and avoid redundant writes | `make test-minimal` |
| [Greeting](greeting/) | Own a ConfigMap, reconcile drift, report status and handle deletion | `make greeting` |
| [Rollout](rollout/) | Watch referenced ConfigMaps and update the Pod template of dependent workloads | `make rollout` |
| [Requests](requests/) | Queue namespaced keys and perform a live read on each attempt | `make requests` |
| [Stream](stream/) | Drive a typed controller from a channel or watch custom resources | `make stream` |
| [Pod node](podnode/src/main.blood) | Map ConfigMap events to Pods and mirror the assigned node in an annotation | `make podnode` |

For an editable project with local dependencies, use the [portable SDK](../docs/SDK.md)
or [export the Greeting operator](../docs/getting-started.md). Use disposable
lab credentials for any live example. The [test launcher](../docs/envtest.md)
creates a local API server and etcd for the minimal controller.
