# A Blood operator for Greetings

The operator creates a ConfigMap with the same name and namespace as a
Greeting. It keeps `data.message` in sync, sets a controller reference,
and reports `ready`, `reason` and `observedGeneration` through the status
subresource. The CRD is in `greeting.yaml`. A sample root looks like this.

```yaml
apiVersion: lab.example/v1
kind: Greeting
metadata:
  name: hello
  namespace: dev
spec:
  message: Hello from Blood
```

## Build

In the controller-runtime-blood checkout, run `make test-greeting` for the
local fixture. To export an independent workspace, run the following from
the checkout. Use a new directory. Export leaves existing files alone.

```sh
make setup-blood
./scripts/new-operator.sh ./my-operator
```

In an exported workspace, use Blood 0.0.25. Set `BLOOD` to the absolute path
of its compiler, for example the original checkout’s `.tools/blood/blood`.
The runtime and its pinned TLS, HTTP, YAML and protobuf dependencies are local source packages.
The build needs no Go installation or network connection. The export
includes the project's Apache License 2.0 and third-party notices.

```sh
cd my-operator/app
BLOOD_OFFLINE=1 "$BLOOD" test -k "offline Greeting"
BLOOD_OFFLINE=1 "$BLOOD" build -o ../greeting
```

The tests in `src/operator_test.blood` use `controller_runtime.ApiScript`.
Add expected HTTP exchanges in order, construct the input with
`Object.from_json`, call `Operator.reconcile` and inspect `script.verify()?`.
This works without starting a server. Unexpected or missing calls fail
verification. The script supplies discovery and object replies and has
no live endpoint.

The stateful alternative in `src/fake_test.blood` registers discovery
with `controller_runtime.ApiFake.new`. Two clients share one in-memory
store. One edits a Greeting while the other reconciles it, including
a stale-write conflict, a status update and cleanup through finalizers.
Use `ApiScript` for exact request order and injected failures. Neither
offline client starts a server or checks Kubernetes authorization.

## Regenerate typed fields

The [operator](src/operator.blood) uses the generated `GreetingV1Spec`
when reading a message. The full `greeting_v1(ns)?` binding also reads
status and conditions. Keeping the input projection small lets a valid
spec repair an invalid status. From the exported `app` directory, check
the generated file against the CRD without touching the application.

```sh
(cd ../crdgen && BLOOD_OFFLINE=1 "$BLOOD" build -o ../generate)
../generate ../greeting.yaml --package=greeting > ../generated.blood
diff -u src/greeting_v1.blood ../generated.blood
```

When changing the schema, review the diff and update the generated
source with the new file. `greeting_v1_type()` returns the version, kind,
list kind and scope for the registry in `src/scheme.blood`. The generator accepts `--version=NAME` for
another served version and `--prefix=Name` to disambiguate types.
Use `--crd=greetings.lab.example` to select the definition in a YAML
stream or a Kubernetes List with several CRDs.

## Package and deploy

For a disposable local Linux cluster, the exported workspace includes
`deploy.yaml`, `sample.yaml` and an offline image builder. From the
workspace root, set `BLOOD` to your absolute compiler path, install Zig
and Python 3 on the build host, then choose a platform.

```sh
./scripts/build-operator-image.sh amd64
./scripts/build-operator-image.sh arm64
```

In the source checkout, `make test-images` builds both and checks the
archive digests, Linux ELF headers, static linkage, file layout and
container configuration. The amd64 target requires x86-64-v3. The arm64
target requires Armv8.2-A with dot product and LSE. Load the matching
`.build/greeting-linux-ARCH.tar` into the container runtime of **each**
disposable node as `localhost/greeting-operator:lab`. The image pull
policy is `Never`. No image is published.

Use only an explicit kubeconfig for your disposable cluster. These
commands create a cluster-wide CRD and a dedicated namespace. From the
exported workspace root, with `LAB_CONFIG` set, run

```sh
kubectl --kubeconfig="${LAB_CONFIG:?set a disposable kubeconfig}" apply -f greeting.yaml
kubectl --kubeconfig="$LAB_CONFIG" wait --for=condition=Established crd/greetings.lab.example
kubectl --kubeconfig="$LAB_CONFIG" apply -f deploy.yaml
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab rollout status deployment/greeting-worker --timeout=90s
kubectl --kubeconfig="$LAB_CONFIG" apply -f sample.yaml
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab wait --for=condition=Ready greeting/hello --timeout=90s
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab get configmap hello -o jsonpath='{.data.message}'
```

The expected message is `Hello from Blood`. Two non-root replicas use
the Pod UID for Lease election. With `--leader-election-warmup`, both
replicas watch Greetings and ConfigMaps and maintain a local cache.
Only the leader reconciles and records Events with the `greeting-worker`
service account. The extra watches let the standby take over using its
existing cache. Remove the flag to save standby memory. The manifest
enables `--leader-election-release-on-cancel` so a graceful shutdown can
clear the Lease after workers stop. A crash still requires expiry. To test
cleanup, delete only the sample Greeting while the operator is running
and check that the ConfigMap disappears. The test namespace and CRD
can then be discarded with the disposable cluster.

## Install the admission Service

This optional lab example uses the same image and the namespace created
above. Keep the cluster isolated. The TLS package is pre-alpha and
unaudited. The default example accepts callers without client credentials.
To require a client certificate, read [Authenticate the API server](#authenticate-the-api-server)
before applying any webhook manifests. Use IPv4 Pod addresses. Limit
network access to the API server and the kubelet probes.

From the exported workspace root, issue a fresh 24-hour identity for the
Service. The offline tool requires a new output directory. It saves only
the public CA certificate, serving certificate and serving private key.
Keep `webhooks/server/issued` private, including any rendered Secret.
Never commit the generated files or print the rendered manifests to logs.

```sh
(cd webhookcert && BLOOD_OFFLINE=1 "$BLOOD" build -o ../issue)
./issue greeting-webhook.greeting-lab.svc webhooks/server/issued
kubectl --kubeconfig="${LAB_CONFIG:?set a disposable kubeconfig}" apply -k webhooks/server
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab rollout status deployment/greeting-webhook --timeout=90s
```

Wait for the rollout before registering the two cluster-wide policies.
The Deployment runs two non-root webhook replicas with token automount
disabled. Each listens on its own Pod IP. The Service forwards port 443
to 9443. Kustomize copies the CA into both configurations. They fail
closed on CREATE and UPDATE of `lab.example/v1` Greetings in `greeting-lab`.
They exclude the status subresource. The controller runs independently.

```sh
kubectl --kubeconfig="${LAB_CONFIG:?set a disposable kubeconfig}" apply -k webhooks
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab create --dry-run=server -o jsonpath='{.spec.message}' -f - <<'YAML'
apiVersion: lab.example/v1
kind: Greeting
metadata:
  name: webhook-check
spec: {}
YAML
```

The expected message is `Hello`. During initial policy propagation,
the API server may briefly report that `spec.message` is required.
A blank string should be rejected by the validating webhook.

### Authenticate the API server

Use the `webhooks-mtls` overlay for **v1 admission only**. It uses the
same serving identity and Service as above. Choose this overlay from
the start. Applying `-k webhooks`, `-k webhooks/server` or `-k .` later
can remove client authentication.

Use a disposable cluster whose API server you can configure. Follow the
[Kubernetes admission guide](https://kubernetes.io/docs/reference/access-authn-authz/extensible-admission-controllers/#authenticate-apiservers)
to give both `MutatingAdmissionWebhook` and `ValidatingAdmissionWebhook`
a `WebhookAdmissionConfiguration` in the API server's
`--admission-control-config-file`. Point each `kubeConfigFile` at a
dedicated kubeconfig on the API server, with an entry for the exact
Service name on port 443. For example, the following file uses paths
inside the API server.

```yaml
apiVersion: v1
kind: Config
users:
- name: greeting-webhook.greeting-lab.svc
  user:
    client-certificate: /etc/kubernetes/greeting/client.crt
    client-key: /etc/kubernetes/greeting/client.key
```

Have a dedicated client CA issue the API server a certificate with
explicit `clientAuth` usage. Every certificate it issues for that usage
can authenticate to this webhook. Keep the client private key on the
API server. Copy only the public client CA certificate, in PEM format,
to `webhooks-mtls/client-auth/client-ca.crt`. The overlay mounts it
read-only from a ConfigMap. Keep the serving CA separate.

Generate the serving files with `./issue` as above, then deploy in order.

```sh
kubectl --kubeconfig="${LAB_CONFIG:?set a disposable kubeconfig}" apply -k webhooks-mtls/server
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab rollout status deployment/greeting-webhook --timeout=90s
kubectl --kubeconfig="$LAB_CONFIG" apply -k webhooks-mtls
```

Repeat the server-side dry run above. Confirm the default message and
rejection of a blank string. The TCP readiness probe checks the listener
only. A successful admission call checks both TLS identities. The webhook
reads the client CA bundle at startup. To rotate CAs, roll out both roots,
switch the API server to the new credential, then roll out the new root
alone. During [cleanup](#clean-up-the-webhook), delete both policies
first and use `delete -k webhooks-mtls/server` for the final command.

### Serve older versions

The optional [versioning](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definition-versioning/)
example changes the CRD **cluster-wide**. Do this only in the same disposable
lab and after the webhook is ready. From the exported project root,
`kubectl apply -k .` also loads the server and admission manifests.
The patch copies the current v1 schema for both older versions and sets
admission to match equivalent versions. The namespace filter stays in
effect. Only v1 is a storage version.

```sh
kubectl --kubeconfig="${LAB_CONFIG:?set a disposable kubeconfig}" apply -k .
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab create -f - <<'YAML'
apiVersion: lab.example/v1beta1
kind: Greeting
metadata:
  name: version-check
spec:
  text: Converted by Blood
YAML
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab wait --for=condition=Ready greeting/version-check --timeout=90s
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab get greetings.v1alpha1.lab.example version-check -o jsonpath='{.spec.greeting}'
kubectl --kubeconfig="$LAB_CONFIG" -n greeting-lab get configmap version-check -o jsonpath='{.data.message}'
```

Both reads should show `Converted by Blood`. Stop any clients using the
older versions, delete the example while the controller is running, and
restore the original v1 CRD before taking down the conversion webhook.
This rollback assumes the lab CRD has always stored only v1.

```sh
kubectl --kubeconfig="${LAB_CONFIG:?set a disposable kubeconfig}" -n greeting-lab delete greeting version-check --timeout=60s
kubectl --kubeconfig="$LAB_CONFIG" apply -f greeting.yaml
kubectl --kubeconfig="$LAB_CONFIG" get crd greetings.lab.example -o jsonpath='{.spec.versions[*].name} {.spec.conversion.strategy}'
```

Confirm the result shows `v1 None`.

### Clean up the webhook

Remove both admission registrations **before** stopping the Service or
letting the certificate expire. This avoids blocking future Greeting
writes. Keep the issued files in place until the server cleanup finishes.

```sh
kubectl --kubeconfig="${LAB_CONFIG:?set a disposable kubeconfig}" delete mutatingwebhookconfiguration greeting-lab-defaults
kubectl --kubeconfig="$LAB_CONFIG" delete validatingwebhookconfiguration greeting-lab-checks
kubectl --kubeconfig="$LAB_CONFIG" delete -k webhooks/server
```

Discard the private lab credentials with the workspace. For another
installation generate a new identity and register its new CA.

## Run against a disposable test API

Blood 0.0.25's TLS library is pre-alpha and unaudited. Use only disposable
credentials. For example, from the exported `app` directory, with a
loopback fixture on port 8001 and the CRD installed, run

```sh
../greeting 8001 dev --watch --workers=4 --conditions --record-events
```

The program takes `ENDPOINT NAMESPACE [options]`. It accepts a concrete
namespace, a selection such as `dev+staging` in watch mode, or `'*'`
across namespaces. A port selects a loopback fixture.
HTTPS uses `--ca-file=PATH` and optionally `--token-file=PATH`. The
`in-cluster` endpoint selects a mounted service account. The `kubeconfig`
endpoint takes `--kubeconfig=PATH` or `--kubeconfig-list=PATH:PATH`
and optionally `--context=NAME`. In a list, the first definition of
each cluster, user and context wins. A trusted gateway can use a path
prefix in `server` and a separate verified `tls-server-name` by enabling
`--kubeconfig-server-options`. HTTP Host stays at the configured authority.
File tokens are reopened on each request. The program does not load an
ambient kubeconfig or execute credential plugins.

To authenticate with a disposable client certificate over HTTPS, supply
`--ca-file=PATH --client-cert-file=PATH --client-key-file=PATH` without a token.
The kubeconfig form accepts paired `client-certificate` and `client-key`
paths or their embedded `-data` forms. Use an unencrypted PEM key and a
leaf-first certificate chain. Restart the operator when either changes.
The client authentication extension to the pinned TLS package is experimental.

HTTP/1.1 is the default. Add `--http2` to require negotiated HTTP/2 on all
outgoing API connections. The process stops if the peer cannot negotiate it.
Workers and watches use separate connections. Neither protocol requires an
external process.

Set `--reconcile-timeout-ms=2500` to give each callback a cooperative
2.5 second deadline. Blocked requests release their connection on timeout.
An interrupted write may have succeeded. Each retry reads current state.

With `--watch`, add `--watch-list` to stream both initial snapshots.
The operator waits for the annotated synchronization bookmark on each
feed. Keep LIST access for fallback and relist after expiry.

If the CRD also serves `lab.example/v1beta1`, pass
`--owner-version=lab.example/v1beta1` to repair and clean up children
created by that earlier version. The manager verifies the alternate
version through discovery at startup. The child's controlling reference
must still match the parent name, kind, namespace and UID. Without this
option only the current `lab.example/v1` version matches.

Use `--refresh-discovery` if the API can add the status subresource after
the worker first discovers the Greeting kind. It refreshes a missing cached
mapping once, before the operation. Existing informer URLs stay bound.

`--conditions` adds a `Ready` condition with observed generation and a
stable transition time. `--record-events` emits best-effort notifications
after status changes. Use `--event-series-ms=60000` with recording to
combine matching occurrences within a minute of each other. Add
`--event-batch-ms=1000` to flush further repeats together after the
first two writes. Manager options include Lease election, health and
metrics listeners, retry limits, scheduling priority and per-controller
rate limits. Run `make test-envtest` in the original checkout to exercise
these examples on a disposable control plane.

The same standalone executable serves loopback admission and conversion
reviews with `webhook 127.0.0.1:9443 --tls-cert-file=server.crt --tls-key-file=server.key`.
The example in `src/webhook.blood` defaults and validates messages and
converts between v1, v1beta1 and v1alpha1. The registry uses v1 as a hub,
so a conversion from beta to alpha runs both steps and checks the
intermediate value. The repository test adds the two extra served
versions and webhook registrations to the test API.

To serve the same endpoints from a running operator, use

```sh
../greeting 8001 dev --watch --webhook-bind-address=127.0.0.1:9443 \
  --tls-cert-file=server.crt --tls-key-file=server.key
```

The local HTTPS listener starts before discovery. All replicas serve
reviews even when controller writes require an elected leader. SIGTERM
closes both services. The same test-only TLS restrictions apply.

## Adapt the operator

In the application package, edit `src/main.blood` to choose the root,
scope and watches. Edit `src/operator.blood` to change the desired child
and its lifecycle. The exported `controller_runtime` package contains the reusable
runtime. The application supplies a `controller_runtime.Operator` layer to
`Manager.serve_operators`. Its callback receives the registration name,
the observed object, a worker-local client, and an optional cache reader.

1. Select the roots you need with `Predicate.operator`. Include terminating
   roots when the operator owns a finalizer. A terminating root may have
   an invalid spec or unavailable status subresource.
2. Validate the resource and check status discovery before creating children.
   Set the finalizer and request a new read before relying on its revision.
3. Give `ensure_controlled` just the owned fields. It performs a live
   read, creates a missing ConfigMap with the controller reference or
   patches the current revision when `data.message` differs. A foreign
   ConfigMap produces `NameConflict` and remains unchanged.
4. Write status only if its owned fields differ. A write conflict
   triggers a new observation before retrying.
5. On deletion, `delete_observed` includes the child's UID and revision.
   Wait for a read confirming absence or replacement, then remove only
   `lab.example/greeting`. Preserve the other finalizers.

A one-shot invocation drains pending retries and delayed checks. With
`--watch`, the manager watches both collections. A Ctrl-C or SIGTERM
requests shutdown. A missing status subresource prevents active writes
but does not strand a terminating Greeting.

The example uses get/list/watch/patch on Greetings, get/patch on
`greetings/status`, and get/list/watch/create/patch/delete on ConfigMaps
in the selected namespace. The client also reads discovery for
`lab.example/v1` and `v1`. Grant create on `events.events.k8s.io` for
recording, add patch for Event series, and grant get/create/patch on `leases.coordination.k8s.io` in the
election namespace if election is enabled. No cluster or kubeconfig is needed for the
repository tests.
