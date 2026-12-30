# Minimal ConfigMap controller

This controller marks ConfigMaps that have `demo.example/enabled=true`.
It adds the annotation `demo.example/ready=true` with an optimistic merge
patch, preserving unrelated fields. It skips up-to-date and deleting objects.

Run `make test-minimal` from the development checkout. In the portable SDK,
run the following from the application directory with Blood 0.0.25.

```sh
BLOOD_OFFLINE=1 blood test -k "minimal controller"
BLOOD_OFFLINE=1 blood build -o ../minimal
```

The offline test uses a scripted Kubernetes client. The development checkout
also runs this controller against a disposable Kubernetes API server with
`make test-native-envtest`. It checks label selection, preservation of a
foreign annotation and data, and convergence on the next run.

## Optional lab run

Use an explicit kubeconfig for a disposable cluster. These commands create
a ConfigMap and allow the controller to patch selected ConfigMaps in `dev`.
The namespace must already exist. The controller needs ConfigMap list,
get and patch access in that namespace, plus watch for continuous operation.

```sh
export LAB_CONFIG=/path/to/lab-kubeconfig
kubectl --kubeconfig "$LAB_CONFIG" -n dev create configmap sample --from-literal=message=hello
kubectl --kubeconfig "$LAB_CONFIG" -n dev label configmap sample demo.example/enabled=true
../minimal "$LAB_CONFIG" dev
kubectl --kubeconfig "$LAB_CONFIG" -n dev get configmap sample -o yaml
kubectl --kubeconfig "$LAB_CONFIG" -n dev delete configmap sample
```

Use `.build/minimal` for the repository build. Add `--watch` for a continuous
run. The special first argument `in-cluster` selects the mounted service
account explicitly. There is no implicit current-context selection.
Use disposable credentials only. The pinned TLS library is unaudited.
