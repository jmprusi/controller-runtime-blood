# Reconcile shard assignments

Run the controller with a finite input channel or [watch ShardAssignments](#watch-shardassignments)
through a manager. Both use the same typed key and optimistic update.

## Read assignments from a channel

This standalone Blood controller puts each assignment into a bounded
channel. Its key is the full tuple `(namespace, name, shard)`. Two workers
can update different shards of one ConfigMap concurrently. Each reads the
current revision and sets only `data["shard-<number>"]` to `ready`. A stale
patch is retried with a fresh read. Replaying a converged assignment
requires just a GET after discovery.

## Run locally

From the repository root, `make test-stream` starts a disposable HTTP/2
fixture. It tests a batch larger than the channel and pending limits,
missing and forbidden objects, retry exhaustion, connection reuse and
invalid input. `make test-envtest` includes a
[real API comparison](../../test/integration/envtest_stream_test.go) with the
upstream Go typed controller. Both workers read a single revision, so
one receives an actual conflict. The harness checks the retry and
submits the same batch again to check that no new patch occurs.

## Use a disposable cluster

Build with `make stream`. Use an explicit trusted kubeconfig for an HTTPS
test API with HTTP/2. Supply an existing ConfigMap and grant `get` and
`patch` on the named ConfigMap. The application also needs API discovery
access. It does not list or watch objects.

```sh
.build/stream --kubeconfig=./fixture.yaml <<'JOBS'
[
  {"namespace":"dev","name":"assignments","shard":9007199254740992},
  {"namespace":"dev","name":"assignments","shard":9007199254740993}
]
JOBS
```

The input limit is 1 MiB and 4,096 assignments. The application validates
the whole list before opening a client. Shards are unsigned 64-bit JSON
integers. For a trusted API gateway with a path prefix or TLS server name
override, pass `--kubeconfig-server-options` before `--kubeconfig`.

The [program](src/main.blood) uses eight buffered messages, up to 32
pending keys and two pooled sessions. Equal pending keys coalesce.
An assignment received while its key runs requests one follow-up.
A missing object needs no work. A forbidden request retires that key.
Other transient errors can consume up to three consecutive attempts.

The program prints one JSON report after the channel and retries drain.
It exits with status 1 on invalid input, setup failure, terminal errors
or exhausted retries. The following report is possible when one patch
conflicts and then succeeds.

```json
{"attempts":3,"successes":2,"errors":1,"retries":1,"terminal":0,"exhausted":0}
```

For an ongoing source, replace the finite sender with the application’s
event producer. Close the channel for a graceful drain. Cancel the scoped
runner for prompt shutdown. Callbacks must cooperate with cancellation.


## Watch ShardAssignments

The second mode gets work from the [ShardAssignment CRD](shardassignment.yaml).
Start it on a disposable API with an existing namespace `dev`. Create
the namespace, CRD and target with a separate lab administrator. Grant
the controller only `list` and `watch` on `lab.example/shardassignments`,
and `get` and `patch` on the target ConfigMap in that namespace. The
example expects API discovery access. Use separate explicit kubeconfigs
for the administrator and controller.

From the project root, install the example CRD and create a fresh target.

```sh
kubectl --kubeconfig="${LAB_ADMIN:?set the disposable admin kubeconfig}" apply -f examples/stream/shardassignment.yaml
kubectl --kubeconfig="$LAB_ADMIN" wait --for=condition=Established crd/shardassignments.lab.example --timeout=60s
kubectl --kubeconfig="$LAB_ADMIN" -n dev create configmap partitions --from-literal=keep=value
```

Run the operator as the restricted service account. Stop it with Ctrl+C.

```sh
.build/stream assignments kubeconfig dev --watch --workers=2 --http2 \
  --kubeconfig="${LAB_WORKER:?set the disposable controller kubeconfig}"
```

For a per-attempt shard field, add
`--log-reconciles --log-constructor=assignments/typed,shard`. The
[log constructor](src/managed.blood) selects the decimal shard number.
The typed logger omits the rest of the assignment key.

In a second terminal, submit an assignment and inspect the target.

```sh
kubectl --kubeconfig="${LAB_ADMIN:?set the disposable admin kubeconfig}" -n dev apply -f - <<'YAML'
apiVersion: lab.example/v1
kind: ShardAssignment
metadata:
  name: east
spec:
  target: partitions
  shard: 42
YAML
kubectl --kubeconfig="$LAB_ADMIN" -n dev wait --for=jsonpath='{.data.shard-42}'=ready configmap/partitions --timeout=60s
```

The [projection](src/managed.blood) reads the most recent cached root.
The `spec.target` must be a ConfigMap name in the root namespace.
The CRD accepts integers from zero through 9,223,372,036,854,775,807.
Duplicate assignments for one target and shard coalesce. A change to a
different target or shard requests the new key. Completed markers are
left in place on deletion or reassignment. A missing target needs no
work, so creating the target later requires another assignment event
or a configured periodic resync.

The manager runs the typed workers only while elected if leader election
is enabled. Each worker uses a session from the registration's own pool.
Its default queue accepts 32 distinct active keys and allows three attempts
on error. The manager stops pending sends and joins active callbacks on
shutdown. The typed callbacks have their own retry policy. Set
`--reconcile-timeout-ms=1500` for an independent deadline on projection
and on each typed attempt. A timeout cancels the target's in-flight call
and retries that key with a fresh budget. `--verify-after-ms` is unsupported.

Use `--metrics-bind-address=127.0.0.1:8080` to observe both queues.
The `assignments` label belongs to root projection. `assignments/typed`
counts actual worker attempts, including retries, deadlines and terminal
outcomes. Initial snapshot keys inherit priority −100 so a live update
can overtake the still-queued startup keys. The [live comparison](../../test/integration/envtest_typed_timeout_test.go)
checks worker and queue samples against upstream controller-runtime.

To order typed work by urgency, add these flags to the operator command.

```sh
--concurrent-priority-queue=assignments/typed --priority-annotation=ops.example/rank
```

Set `metadata.annotations["ops.example/rank"]` on a ShardAssignment to a
signed decimal string such as `"20"`. Larger values run first. Two sources
that project to the same namespace, target and shard share a pending key.
Its highest priority wins. A running attempt finishes before that key can
run again. The [shared tests](../../test/conformance/typed_concurrent_priority_test.go)
exercise ordering under load, retries and shutdown.

This option replaces the typed queue only. It owns retry timing, so omit
`--max-attempts`, retry and reconcile rate flags. Reconcile counters remain
available under `assignments/typed`. Built-in workqueue metrics cover the
projection queue only in this mode.

`make test-assignments` checks the Go and Blood hosts against the same
fixtures. The [live comparison](../../test/integration/envtest_managed_typed_test.go)
installs the CRD and checks the standalone binary, both project hosts
and upstream `controller.NewTyped` with `source.TypedKind`. It forces a
conflict between adjacent shard IDs above the exact range of a double,
checks an idempotent metadata update and exercises the maximum shard ID.

After stopping the example, delete the assignment and target. Discard
the CRD with the disposable cluster.

```sh
kubectl --kubeconfig="${LAB_ADMIN:?set the disposable admin kubeconfig}" -n dev delete shardassignment east
kubectl --kubeconfig="$LAB_ADMIN" -n dev delete configmap partitions
```
