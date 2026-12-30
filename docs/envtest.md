# Test an operator against disposable Kubernetes

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

The [Blood launcher](../cmd/blood-envtest/) starts local etcd and
kube-apiserver binaries, waits for readiness over verified HTTPS, runs
one trusted test program, then terminates and reaps its children.
The [test library](../pkg/envtest/) configures the same client and
manager an operator uses. The [test program](../test/nativeclient/src/main.blood)
runs the minimal controller and a two-version Note CRD, checks owner
references and status, and verifies that a second reconciliation leaves
resource versions unchanged.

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
  "$tmp/run" "$root/.build/nativeclient" --timeout-ms=30000
rmdir "$tmp"
```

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

Add `ctrl`, `mirror` and `mirror.envtest` as workspace dependencies, as in
the [consumer manifest](../test/nativeclient/package.blood). The
launcher supplies `BLOOD_ENVTEST_ENDPOINT` and `BLOOD_ENVTEST_DIR` with
the local API URL and the directory holding CA and token files.

```blood
let config = mirror.envtest.Environment.current()?.config()?
let api = config.client()?
defer mirror.runtime.ApiClient.close(move api)
let installed = mirror.envtest.install_crd(mut api, definition_json)?
```

Pass one complete `apiextensions.k8s.io/v1` CRD in JSON. Installation
attempts one create. A duplicate returns the Kubernetes conflict. After
creation it polls for `Established` and checks every served version's
discovery mapping, resource name and scope. The 10-second polling limit
is checked between API calls. The supervisor also bounds the full test.

## Limits

Only use trusted, stable local executables and a private workspace parent.
The test runs as your OS user. Environment filtering and private files do
not isolate malicious code. The child has administrator access to this
temporary cluster. Keep credentials and test artifacts private.
A hard kill of the supervisor can leave servers and a workspace behind.
The control plane has no scheduler, kubelet or workload controllers.
See [remaining test features](../COMPATIBILITY.md#tests-and-development-tools).
