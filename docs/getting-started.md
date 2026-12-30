# Start a Blood operator

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

The [Greeting example](../examples/greeting/README.md) reconciles a custom
resource into an owned ConfigMap. It handles finalizers, conflicting writes,
status, shared watches, drift, deletion and replacement. Run the tests or
export an independent editable Blood workspace with a new directory name.

```sh
make test-greeting
./scripts/new-operator.sh ./my-operator
compiler="$PWD/.tools/blood/blood"
cd my-operator/app
BLOOD_OFFLINE=1 "$compiler" build -o ../greeting
```

Edit `app/src/main.blood` to register the resources and watches, and
`app/src/operator.blood` to implement your policy. The exported project
includes the runtime, TLS, HTTP, YAML and protobuf sources, the CRD, a binding generator
and a lab certificate tool. It builds offline with the same compiler
and a native linker. The operator requires no Go
process, shell, curl or kubectl at runtime.

Back in this checkout, these commands run the same policy against a
disposable loopback API on port 8001 with the [CRD](../examples/greeting/greeting.yaml)
installed. Each command can create or change resources. Run one at a time.

```sh
make greeting controller-lab reference
.build/greeting 8001 dev --watch --workers=4 --conditions --record-events
.build/controller-lab operator 8001 dev --watch --workers=4 --conditions --record-events
.build/reference operator 8001 dev --watch --workers=4 --conditions --record-events
```

For an operator over built-in kinds, try [ConfigMap rollouts](../examples/rollout/README.md).
It registers Deployments, StatefulSets and DaemonSets, subscribes to
their referenced ConfigMaps, and writes only the workload's Pod template
annotation. The [real API test](../test/integration/envtest_rollout_test.go)
denies the service account individual ConfigMap GETs.

## Package the operator for a disposable cluster

Run `make test-images` to build and inspect two single-platform image
archives. It requires Blood, Zig and Python 3 on the build host. The
[packager](../scripts/build-operator-image.sh) uses the compiler's Linux IR
and Zig's static musl linker, then writes both OCI and Docker metadata.
No registry or container daemon is used. Each archive contains one
statically linked Blood executable and the Blood license.

| Local archive | CPU requirement |
| --- | --- |
| `.build/greeting-linux-amd64.tar` | x86-64-v3 |
| `.build/greeting-linux-arm64.tar` | Armv8.2-A with dot product and LSE |

The [deployment](../examples/greeting/deploy.yaml) runs two non-root replicas
in `greeting-lab`. They share a namespaced service account and elect a leader
with a Lease. Both warm their caches. Only the leader reconciles.
Load the matching archive under `localhost/greeting-operator:lab`
on each test node before deploying. The manifest uses `imagePullPolicy: Never`.
The [standalone instructions](../examples/greeting/README.md#package-and-deploy)
cover the CRD, deployment and [sample resource](../examples/greeting/sample.yaml).
An [optional webhook deployment](../examples/greeting/README.md#install-the-admission-service)
uses the same image with separate Pods and a ClusterIP Service.

`make test-envtest` [submits the manifests](../test/integration/envtest_deployment_test.go)
to a temporary Kubernetes API server. It runs two local copies of the
operator with the Deployment's arguments and short-lived credentials.
It stops the leader and verifies its peer can update the same child, finish
cleanup and release the Lease. The test also checks RBAC, status and Events. Envtest has
no kubelet. The [archive tests](../test/integration/operator_images_test.go) check the
image and binary separately.
