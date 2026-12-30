# Roll out workloads when a ConfigMap changes

This example uses one Blood operator to watch `apps/v1` Deployments,
StatefulSets and DaemonSets. It changes a Pod template annotation when a
referenced ConfigMap changes. Kubernetes workload controllers handle
replacement Pods according to each workload's update strategy. An
`OnDelete` strategy still requires manual Pod deletion.

**Use an isolated test API and disposable credentials.** The pinned
Blood TLS package is pre-alpha and unaudited.

## Run the example

From the checkout, build with `make rollout`. On a loopback test API on
port 8001, the following watches three kinds in the `dev` namespace.

```sh
.build/rollout 8001 dev --watch --workers=2 --metadata-only \
  --workload=Deployment --workload=StatefulSet --workload=DaemonSet
```

`--watch` is required. With no `--workload` the operator watches only
Deployments. Use `'*'` to cover all namespaces. The [endpoint modes](../../docs/client.md#transport-and-credentials)
also work here. The two host binaries use `rollout` before the endpoint.

`--metadata-only` requests Kubernetes partial metadata for the ConfigMap
LIST and WATCH shared by these workloads. The operator still reads full
workloads to find references in each Pod template. If the server returns
full ConfigMap JSON, the cache retains only metadata. This option leaves
RBAC requirements and rollout decisions unchanged.

Opt in on the workload's metadata. A minimal example is shown below.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: worker
  namespace: dev
  labels:
    reload.lab.example/enabled: "true"
spec:
  selector:
    matchLabels:
      app: worker
  template:
    metadata:
      labels:
        app: worker
    spec:
      containers:
        - name: worker
          image: example.invalid/worker
          envFrom:
            - configMapRef:
                name: settings
                optional: true
```

The image is deliberately a placeholder. The test only needs a validated
Pod template, with no scheduler, kubelet or image download.

## How it works

The [manager](src/main.blood) registers a separate queue for each kind.
The [operator](src/operator.blood) uses one dynamic subscription per
workload to track the unique ConfigMap names in its Pod template.

- The parser handles ConfigMap volumes, projected volume sources, `envFrom`
  and `env[].valueFrom.configMapKeyRef` in ordinary and init containers.
  Secrets and unrelated strings never become dependencies.
- An initial list and shared watch cover ConfigMaps in the workload's
  namespace. The cache holds the collection. Only matching dependencies
  enqueue this workload. `reader.revisions` reads selected UIDs and
  resourceVersions in one snapshot without copying data fields.
- The operator writes compact JSON into
  `spec.template.metadata.annotations["reload.lab.example/configmaps"]`.
  Missing references have the value `null`. A typical value is
  `{"settings":{"uid":"u1","resourceVersion":"23"}}`. Changes to metadata
  alone also change the resourceVersion and can initiate a rollout.
- A matching snapshot causes no write. Removing the last reference clears
  only the managed annotation and detaches the subscription. Removing the
  opt-in label stops management and leaves the existing template alone.
  Each patch includes the observed workload resourceVersion.

Grant `get`, `list`, `watch` and `patch` on the selected workload kinds and
`list` and `watch` on ConfigMaps in the participating namespaces. The
operator also needs API discovery. An all-namespace root needs cluster-wide
list and watch permission on that kind. Grant patch access only where
updates are intended.

`make test-rollout` runs the Go and Blood black-box fixtures.
`make test-envtest` includes a [Kubernetes API test](../../test/integration/envtest_rollout_test.go)
that denies individual ConfigMap GETs, checks all three workload types
and verifies the exact generation changes on create, update, delete,
replacement, and removal of the final reference.
