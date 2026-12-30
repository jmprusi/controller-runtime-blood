# controller-lab

This Blood executable runs the example policies used in the shared
[conformance suite](../../test/conformance/). Use it to try a controller
configuration or compare behavior with the [Go reference](../../test/reference/).
To build your own operator, start with the [packages](../../pkg/) or
[minimal example](../../examples/minimal/).

## Try a sample

From the repository root, build the executable with `make controller-lab`.
These commands assume a disposable Kubernetes API on loopback port 8001.
The second command can write to ConfigMaps in `dev`.

```sh
.build/controller-lab client 8001 list v1 ConfigMap --namespace=dev
.build/controller-lab reconcile 8001 v1 ConfigMap --namespace=dev
```

The default policy copies `data.message` into the `mirror.blood.dev/message`
annotation for ConfigMaps labelled `mirror.blood.dev/enabled=true`.
It runs once unless you pass `--watch`.

| Command | What it exercises |
| --- | --- |
| [client](../../docs/client.md) | Kubernetes discovery, reads, writes and subresources |
| [reconcile](../../docs/controllers.md) | A sample annotation policy on one resource kind |
| [manager](../../docs/manager.md) | Multiple controllers, shared caches and leader election |
| [operator](../../examples/greeting/) | An owned ConfigMap, finalizers and Greeting status |
| [webhook](../../docs/webhooks.md) | Admission and conversion handlers |
| [rollout](../../examples/rollout/) | Workloads that reference ConfigMaps |
| [requests](../../examples/requests/) | Reconciliation by namespaced key |
| [assignments](../../examples/stream/) | A typed controller for shard assignments |

Earlier checkouts called this executable `mirror`. Use `controller-lab` for
the Make target and binary. The `controller_runtime` import and the existing
Kubernetes labels, annotations and metric names are unchanged.
