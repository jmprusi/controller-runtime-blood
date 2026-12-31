# Test an operator against disposable Kubernetes

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

The [Blood launcher](../cmd/blood-envtest/) starts local etcd and
kube-apiserver binaries, waits for readiness over verified HTTPS, runs
one trusted test program, then terminates and reaps its children.
The [test library](../pkg/envtest/) configures the same client and
manager an operator uses. The [test program](../test/nativeclient/src/main.blood)
checks named users, installs a directory of CRDs, adds a served version
to the Note API, and runs an operator twice. It checks owner references,
status and stable resource versions, then exercises scoped cleanup.
It also tests mutation, validation and CRD conversion over HTTPS.

## Attach to a test API you already own

Pass an explicit `ctrl.Config` to [`with_attached`](../pkg/envtest/README.md#attach-to-an-existing-test-control-plane).
The function verifies API discovery and runs the callback without taking
ownership of the server. It keeps CRDs by default. Choose `.CreatedOnly`
to remove new definitions when the callback returns. `.AllInstalled` can
also delete existing CRDs and all their instances. Use it only on a
disposable cluster. The [attachment test](../test/nativeclient/src/attach.blood)
uses a second client on the same isolated local server.

## Test admission and conversion

Start the [prepared listener](../pkg/envtest/README.md#install-local-admission-webhooks)
before installing admission rules. It supplies the loopback address and
CA for both webhook configurations and CRD conversion. Installations can
be updated in place. The [admission fixture](../test/nativeclient/src/webhooks.blood)
uses dry-run writes to wait for mutation and denial, then checks that no
object was stored. Removing the certificate files leaves the registration
objects on the control plane. Delete them explicitly if the server will
outlive the test.

For a multi-version CRD, pass a [conversion policy](../pkg/envtest/README.md#route-crd-conversion-through-the-listener)
to `with_crds` while the listener is running. The [Example fixture](../test/nativeclient/src/conversion.blood)
writes `spec.text` in v1beta1 and reads it as `spec.message` in v1. The
UID stays the same. Both requests use v1 ConversionReview envelopes.

## Run without a Go test harness

Run `make test-live-blood` to build the launcher and operator, start the
two servers, exercise the controller and check cleanup. This uses no Go
toolchain. To run your own executable, adapt the equivalent commands below.
Use physical absolute paths. The working directory passed to the launcher
must be new and have an existing, trusted parent.

```sh
make setup-envtest blood-envtest nativeclient
root=$(pwd -P)
tmp=$(mktemp -d "$root/.build/lab.XXXXXX")
"$root/.build/blood-envtest" "$root/.tools/envtest-1.37.0" \
  "$tmp/run" "$root/.build/nativeclient" --timeout-ms=30000 \
  --user=writer,operators,team-a --user=reader
rmdir "$tmp"
```

The sample uses both named users. A custom test can omit `--user`.
A successful run exits zero. The test receives no command-line arguments.
A failure reports a phase or exit code without forwarding the child's logs.
The deadline is 30 seconds by default, configurable from 1 to 300000 ms.
Each server has its own 20-second startup limit. The launcher reports 124
on timeout and 128 plus the signal number on handled interruptions.

Run `make test-native-envtest` for the [Go process checks](../test/integration/native_envtest_test.go).
They verify private files, server startup failure, invalid test executables,
timeout, signal handling, child removal and refusal to overwrite existing
directories. `make test-envtest` runs the
separate Go-managed comparisons with upstream controller-runtime.

If the launcher reports `cannot reserve a loopback port`, the local
environment must allow processes to listen on 127.0.0.1. In a shell
that permits loopback only through the Go test runner, prepare the binaries
with `make setup-envtest blood-envtest nativeclient`, then run this check
from the repository root. It launches the same Blood test program.

```sh
go test -C test -count=1 -tags=bloodenvtest -run '^TestBloodEnvtestNativeClient$' ./integration
```

## Use the test package

Add `ctrl`, `controller_runtime` and `controller_runtime.envtest` as workspace dependencies, as in
the [consumer manifest](../test/nativeclient/package.blood). The
launcher supplies `BLOOD_ENVTEST_ENDPOINT` and `BLOOD_ENVTEST_DIR` with
the local API URL and the directory holding CA and token files.

```blood
let config = controller_runtime.envtest.Environment.current()?.config()?
let api = config.client()?
defer controller_runtime.ApiClient.close(move api)
let installed = controller_runtime.envtest.install_crd(mut api, definition_json)?
```

Pass one complete `apiextensions.k8s.io/v1` CRD in JSON. Installation
attempts one create. A duplicate returns the Kubernetes conflict. After
creation it polls for `Established` and checks every served version's
discovery mapping, resource name and scope. The 10-second polling limit
is checked between API calls. The supervisor also bounds the full test.

## Add a user while the test server is running

A trusted test launched by `blood-envtest` can request a client certificate
after installing its RBAC rules. Choose a name distinct from all startup
users. Groups are optional.

```blood
let env = controller_runtime.envtest.Environment.current()?
let user = env.issue_user("analyst", ["readers"])?
defer controller_runtime.envtest.IssuedUser.cleanup(move user)?
let reader = user.config()?.client()?
defer controller_runtime.ApiClient.close(move reader)
```

The launcher creates a separate client CA for the disposable server.
The test child has administrator access to its signing key. Issuance is
unavailable for attached clusters. Cleanup removes the files. A client
that already loaded the certificate can still use it until the certificate
expires or the local server stops. See the [15-minute certificate policy](../pkg/envtest/README.md#issue-a-certificate-after-startup)
and [RBAC example](../test/nativeclient/src/issue_user.blood).

## Install and update a directory of CRDs

```blood
let options = controller_runtime.envtest.CRDInstallOptions {
    paths: ["config/crd", "override.yaml"],
    error_if_path_missing: true,
}
let installed = controller_runtime.envtest.install_crds(mut api, options)?
```

Paths are relative to the test process's working directory. Prepare files
inside the fixture or pass absolute paths from your test program.
The [manifest loader](../pkg/envtest/README.md#install-crds-from-files)
accepts regular YAML and JSON files, including multiple documents.
It reads a directory in filename order and uses the last matching
definition for each CRD. Existing definitions are updated in place.
The call waits until each served version is discoverable.

For scoped setup, use [`with_crds`](../pkg/envtest/README.md#clean-up-crds)
to request deletion of newly created definitions on exit. Existing CRDs
remain installed, including updates from the test. `uninstall_crds` deletes
the specified observed definitions explicitly. Removing a CRD also removes
its instances. Both cleanup paths guard against same-name replacements.

## Use generated manifests directly

Pass complete JSON strings to `CRDInstallOptions.definitions` or
`WebhookInstallOptions.configurations`. A fixture can mix these with
paths. This lets a test generate a schema or admission rule in memory
and use the same local setup and cleanup as a checked-in manifest.

[The CRD fixture](../test/nativeclient/src/manifests.blood) installs a
generated Meter and an existing Tag from disk. Scoped cleanup removes the
Meter and preserves the Tag’s UID. [The admission fixture](../test/nativeclient/src/webhooks.blood)
combines an inline mutator and a validating webhook from disk, then
checks allowed and rejected dry runs against the same local listener.

Read the [input limits and ordering rules](../pkg/envtest/README.md#combine-in-memory-definitions-with-files)
before combining sources.

## Test access with a second identity

```blood
let env = controller_runtime.envtest.Environment.current()?
let writer = env.user_config("writer")?.client()?
defer controller_runtime.ApiClient.close(move writer)
```

The supervisor provisions each requested user with a distinct private
token at startup. The supplied groups confer only the permissions granted
by Kubernetes. The [same RBAC test](../test/integration/envtest_users_test.go)
runs with Go-issued certificates and Blood-issued fixture tokens. It
checks both identities, observes a denied write, grants only ConfigMap
creation to `team-a`, then checks that the reader still cannot write and
the writer cannot read. See [user limits](../pkg/envtest/README.md#exercise-rbac-with-named-users).

## Limits

Only use trusted, stable local executables and a private workspace parent.
The test runs as your OS user. Environment filtering and private files do
not isolate malicious code. The child has administrator access to this
temporary cluster. Keep credentials and test artifacts private.
A hard kill of the supervisor can leave servers and a workspace behind.
The control plane has no scheduler, kubelet or workload controllers.
See [remaining test features](../COMPATIBILITY.md#tests-and-development-tools).
