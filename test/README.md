# Conformance and reference code

This directory contains the optional comparison harness for
[controller-runtime-blood](../README.md). The root [Blood workspace](../workspace.blood)
builds the runtime, operators and developer tools. None of the Go code
in this directory is linked into a Blood controller or included in the SDK.

| Directory | Role |
| --- | --- |
| [conformance](conformance/) | Runs the same black-box tests against two controller executables |
| [reference](reference/) | Implements the project contract in Go with a local queue, cache and dispatcher |
| [integration](integration/) | Exercises both hosts, compares selected upstream APIs and runs live Kubernetes checks |
| [integration/upstream](integration/upstream/) | Isolates the upstream manager in its own process for resource measurements |
| [wirecontract](wirecontract/) | Checks the native protobuf schema, codec and watch frames against the pinned Kubernetes serializers |
| [bloodclient](bloodclient/) | Blood consumer for typed, generated and fake-client tests |
| [nativeclient](nativeclient/) | Blood operator test for the native [test launcher](../docs/envtest.md) |

## Run comparisons

Run Make commands from the repository root. The
[Go module](go.mod) requires Go 1.26 or newer. Tests use loopback
fixtures or their own API server and etcd. No personal kubeconfig is needed.

```sh
make test
make test-race
make test-protobuf
make verify-live
```

To exercise one exact contract against both executables, first run
`make reference controller-lab` and then select the same test for each host.

```sh
go test -C test -count=1 -exec "env CONTROLLER=$PWD/.build/reference" -run '^TestMirror$/queue' ./conformance
go test -C test -count=1 -exec "env CONTROLLER=$PWD/.build/controller-lab" -run '^TestMirror$/queue' ./conformance
```

See the [verification results](../docs/testing.md#verification-snapshot),
[compatibility checklist](../COMPATIBILITY.md) and [live benchmarks](../benchmarks/LIVE.md).
For operator development, `make verify-blood` and `make test-live-blood`
run independently of this Go module.
