# Run background tasks

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

- [Share application values with manager callbacks](#share-application-values-with-manager-callbacks)
- [Add tasks to a running manager](#add-tasks-to-a-running-manager)
- [Run replicas with leader election](#run-replicas-with-leader-election)

Use a [Runnables layer](../pkg/manager/runnables.blood) for work that has its
own lifetime alongside the controllers. Register each task by a unique DNS
label with `manager.add_runnable(name, needs_leader)?`. The manager accepts
up to 32 tasks in watch mode. Each gets an independent `ApiClient` with
the first controller's endpoint and credentials. Go exposes
`Manager.AddRunnable(name, needsLeader, callback)`.

- A task with `needs_leader = false` starts after discovery on every
  replica, including standbys.
- A task with `needs_leader = true` waits for election when enabled.
- Successful completion ends just that task. An error stops the manager.
  Use cancellable waits and API calls. The manager joins its tasks on
  shutdown and on leadership loss.

The [monitor example](../cmd/controller-lab/src/monitors.blood) checks a required
object with a live GET. A missing object or failed GET stops the manager.
Use `0` to run once or a period of 1–86,400,000 ms between reads. No
object data is printed. This example checks one ConfigMap every minute.

```sh
.build/controller-lab manager 8001 --watch --cache \
  --controller=messages,v1,ConfigMap,dev,message \
  --monitor-object=settings,all,v1,ConfigMap,dev,required,60000
```

Replace `all` with `leader` to restrict the task to the elected replica.
Use `elected` to start the task on every replica and wait for the public
election notification before issuing any API call. The check runs
independently of cache sync and is not a startup barrier.
Supply `Runnables` around `Manager.serve_with_runnables` for annotation
controllers or add `Operator` and `Requests` for
`Manager.serve_mixed_with_runnables`. To combine custom checks and
webhooks, use `Manager.serve_services(move manager, address, .Some(server))`
with all five layers, including `HealthChecks` and `Webhooks`. Pass
`.None` to disable HTTPS. `manager.run_services(address, webhook)` accepts
cancellation from the caller.

## Share application values with manager callbacks

Set `manager.context_values.insert("tenant", tenant.clone())` before
startup. Use `api.context_value("tenant")` in an operator, a request
handler or a runnable. A source can read `emitter.context_value("tenant")`.
A managed typed callback receives the same values through
`logger.context_value("tenant")` even when logging is disabled. The
[example](../test/bloodclient/src/channel.blood) supplies the namespace
to sources, workers and both kinds of runnable.

The manager takes a read-only snapshot for the run. A missing value returns
`.None` and an empty value returns `.Some("")`. Values stay out of request
headers and log fields. Standalone clients and pooled transport sessions
have no manager context. Use the manager handle or the surrounding task
scope for cancellation.

Use [`set_base_context`](../pkg/manager/group_context.blood) when callbacks
need a typed value that differs by startup group. The factory runs
synchronously once for each of the three groups when you register it.
It can capture application settings. A second registration returns an
error without invoking the new factory.

```blood
@derive(std.Json)
priv struct Settings { region: str, writes: bool }

// For a manager created by Manager.requests().
manager.set_base_context<controller_runtime.RequestController, Settings> { group =>
    Settings { region: region.clone(), writes: group == .Leader }
}?
```

Read `api.base_context<Settings>()?`, `emitter.base_context<Settings>()?`
or `logger.base_context<Settings>()?`. Each read decodes a fresh copy from
an in-memory JSON snapshot. The value is absent when there is no factory
or no manager scope. A decode error propagates as `std.json.Bad`. Keep
these values small and use task cancellation for deadlines.

| Callback | Group |
| --- | --- |
| All-replica tasks, shutdown hooks and controllers configured with `.All` | `.AllReplicas` |
| Sources that start on standby under warmup | `.Warmup` |
| Other tasks, controllers and typed workers, including workers that start after warmup | `.Leader` |

The group identifies the startup policy. A `.Leader` value can also be
available when leader election is disabled. Use the manager handle to
inspect leadership. The [typed builder](../test/bloodclient/src/typed_builder.blood)
checks that the handler sees the value while a borrowed HTTP session
stays outside that scope.

Upstream creates additional contexts for internal servers and caches.
The Go test reference accepts `Manager.BaseContext` once per run,
preserves caller overrides and honors both parents' cancellation and
deadlines. Blood uses its task scopes for cancellation.

## Add tasks to a running manager

Use the [manager handle](../pkg/manager/manager_handle.blood) to register work
from another task or wait for the replica to acquire leadership. Reserve
slots before startup. The total of static tasks and reserved slots cannot
exceed 32. Zero slots gives election and startup notifications alone.

```blood
let control = ManagerControl.new(2)?
defer ManagerControl.close(move control)
manager.handle = .Some(control.handle())
manager.add_runnable("setup", false)?
// Supply a Runnables layer and run the manager in this scope.
```

Inside `Runnables.run`, get `api.manager_handle()` and call
`handle.add_runnable("reload", true)?`. The same layer handles `reload`
after leadership. A scoped caller outside the manager can call
`control.handle().wait_started()` first. The waits return false when
cancelled or stopped before notification. `wait_elected()` also succeeds
when election is disabled. Leadership loss stops the manager. Election
is a one-time event, so a recorded election remains observable after stop.
Names and slots stay reserved when tasks finish. Use a fresh control
for a new manager.

In Go assign the result of `NewManagerHandle(limit)` to `Manager.Handle`.
Select on `Started()` or `Elected()` alongside `Stopping()` or the caller's
context. Use `handle.AddRunnable(name, needsLeader, callback)` to submit work.

Call `handle.stop()` from a worker, a runnable or the surrounding application
to request orderly shutdown. The first request returns true. Repeated
requests return false. A stop before startup is remembered and prevents
discovery. Once stopping begins, new registrations are rejected. The
request returns immediately, so the caller can finish its callback.
Wait for the manager to return to know that all work has joined and any
requested Lease release has finished. The Go equivalents are `Stop()`
and `Done()`.

For a bounded run on a local fixture, pass `--stop-after-ms=30000` to
`manager --watch`. The 1–86,400,000 ms budget includes discovery, cache
sync and election. This example uses the same public handle.
The [live shutdown check](../test/integration/envtest_manager_stop_test.go)
compares cancellation of a leader's pending HTTP/2 request and Lease
release with cancelling the context passed to upstream `Manager.Start`.

The CLI lets a monitor register another on its first successful GET.
Parent and child declarations may appear in any order. Unknown names,
cycles and duplicates fail before discovery.

```sh
.build/controller-lab manager 8001 --watch --cache \
  --controller=messages,v1,ConfigMap,dev,message \
  --monitor-object=setup,all,v1,ConfigMap,dev,required,0 \
  --monitor-after=setup,reload,leader,v1,ConfigMap,dev,settings,60000
```

The [live comparison](../test/integration/envtest_manager_add_test.go) checks
registration on standby, election notification, leader-only dispatch and
a second addition from a task already running as leader.

## Run replicas with leader election

Election is optional and requires `manager --watch`. Give all replicas
the same lock type, namespace and name, and **give each replica a unique
identity**. Use DNS labels for the namespace and identity, and a DNS
subdomain for the lock name. Set a different probe port for each replica
on the same host.

```sh
.build/controller-lab manager 8001 --watch --cache \
  --controller=messages,v1,ConfigMap,dev,message \
  --leader-elect --leader-election-namespace=locks \
  --leader-election-id=mirror --leader-election-identity=replica-a \
  --health-probe-bind-address=127.0.0.1:8081
```

For a second replica use `replica-b` and port `8082`. Both binaries default to a [coordination.k8s.io/v1 Lease](https://kubernetes.io/docs/reference/kubernetes-api/coordination/lease-v1/).
The namespace must exist. In addition to controller permissions, grant
`get`, `create` and `patch` on `leases` in that namespace.

You can explicitly select `--leader-election-lock=lease` or run the
`--leader-election-lock=configmap` example. Both require `--leader-elect`.
For the latter, grant those three verbs on `configmaps`. The example stores
a client-go election record in the `control-plane.alpha.kubernetes.io/leader`
annotation. It preserves unrelated fields and uses `resourceVersion` on
each patch. A missing or malformed annotation on an existing ConfigMap
blocks acquisition. All replicas must agree on one store. Changing stores
during a rolling deployment can elect two leaders.

Set `--leader-election-label=lab.example/role=operator` to label the
lock. Repeat for distinct keys. The manager sets these labels on create,
acquisition, renewal and voluntary release. It preserves unrelated
labels. In Blood use `LeaderElection.labels` and in Go use `LeaderElection.Labels`.

To coordinate work through another cluster, set
`--leader-election-kubeconfig=/path/to/management.yaml` and optionally
`--leader-election-context=management`. The election client uses its own
server, credentials and CA for lock discovery, reads and writes. The
controller still uses its workload client. The management account needs
permissions for the selected lock. Both endpoints must resolve before workers
start. On discovery or authentication failure the manager does not fall
back to the workload endpoint. A missing Lease permits creation only
after an actual HTTP 404 with a consistent Kubernetes status.

In Blood set `LeaderElection.config = .Some(ElectionClientConfig { ... })`
and in Go set `LeaderElection.Config`. The library also accepts a verified
HTTPS endpoint, token or certificate files, optional certificate reload
and an independent HTTP/2 setting. The [two-cluster test](../test/integration/envtest_release_test.go)
checks real renewals, label repair and release across upstream Go and
both Blood entry points. The ConfigMap comparison uses an application
implementation of [client-go's lock interface](../test/integration/envtest_custom_lock_test.go).

### Supply a lock from your application

Set `LeaderElection.lock = .Custom`, provide an
[`ElectionLocks` layer](../pkg/leaderelection/election_lock.blood) and call
`Manager.serve_requests_with_lock` for a request controller. The
`serve_with_lock` and `serve_services_with_lock` variants cover annotation
controllers and mixed applications. The Go reference accepts
[`LeaderElection.Lock`](../test/reference/election_lock.go).

The provider owns its credentials and transport. Leave the separate
election client unset. Return `None` from `read` only on confirmed
absence. For `write`, create exclusively when the version is empty.
Otherwise compare and swap the supplied version. Report a conflict as
409 and return the committed record with its fresh revision on success.
Calls are serialized. Honor cancellation and keep the provider alive
through the final release, which can run after workers have joined.

The [Blood example](../test/bloodclient/src/lock_provider.blood) uses
`ElectionRecord.from_configmap` and `record.configmap_body` with an
independent API client. The [live test](../test/integration/envtest_lock_provider_test.go)
forces an intervening write. Both managers stay idle until their retry wins
the lock, then release it without losing the external change.

| Timing flag | Default in seconds | Meaning |
| --- | ---: | --- |
| `--lease-duration` | 15 | How long another replica must observe this leader's Lease unchanged before attempting takeover |
| `--renew-deadline` | 10 | How long the leader can go without a confirmed renewal before stopping |
| `--retry-period` | 2 | How long to wait between attempts |

Use positive whole seconds with `lease-duration > renew-deadline > retry-period`.
All replicas perform discovery. By default, only the elected replica starts
controller lists, watches and repairs. A standby serves health checks and returns 503
for readiness. It observes the current Lease duration using a local
monotonic clock. A changed record restarts its wait.

Pass `--leader-election-warmup` with `--leader-elect --watch` to start
sources while waiting for the Lease. A standby maintains its cache,
indexes and pending keys. Repeated changes to the same key coalesce.
It waits for both election and cache synchronization before reconciling.
Leader-only background tasks wait for election. A failed watch can stop
a warm standby. Each standby consumes extra watch capacity and memory.

In Blood set `LeaderElection.warmup` and in Go set `LeaderElection.Warmup`.
The [live handoff test](../test/integration/envtest_warmup_test.go) uses
`EnableWarmup` with an upstream manager. While a peer holds the Lease it
changes, deletes and replaces Greetings. The new leader uses the existing
watch streams and reconciles the current UIDs and generations.

### Test a blocked election

Use `FakeElectionLock` when a test needs to control leadership without
creating a Lease. Set `LeaderElection.lock` to `.Custom` and configure the
manager and fixture with the same namespace, lock ID and replica identity.
Keep the fixture alive across the manager run and share its control handle
with the test task.

```blood
let lock = controller_runtime.FakeElectionLock.new(election)?
defer controller_runtime.FakeElectionLock.close(move lock)
let control = lock.control()
control.block()
run_case(control)?
```

Pass the copyable `FakeElectionControl` to a helper such as `run_case`
that sets up the manager. The shareable layer borrows the state from
that parameter. For a request controller supply
`controller_runtime.FakeElectionProvider(control.state)` alongside your
request handler and call `Manager.run_requests_with_lock(move manager)?`.
See the [complete test application](../test/bloodclient/src/fake_election.blood).

The initial record names this replica and has a one-second duration.
Blood observes the normal expiry rule before taking over a nonempty
record. A test should wait for `control.blocked_writes()` to increase
or for work to begin. Avoid assuming a particular startup delay. Call
`control.unblock()` to permit acquisition on the next attempt and
`control.current()` for an owned snapshot. The fixture checks the lock
name, namespace and revision on writes. It has no Kubernetes metadata
for storing labels.

Blocking rejects writes immediately. Reads still return the last confirmed
record. A test can block before startup, wait for a rejected acquisition,
unblock the fixture and observe the first reconciliation. Blocking again
during renewal exercises leadership loss after the configured deadline.

The [paired checks](../test/reference/fake_election_test.go) use the
[upstream fake](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/leaderelection/fake).
The [live comparison](../test/integration/envtest_fake_election_test.go)
permits only ConfigMap reads and watches. It checks that a blocked replica
does no work, the elected one reads its object once and failed renewals
stop the manager. The fixture lives inside one process and cannot coordinate
replicas in a deployment.

### Choose when each controller starts

Set `--controller-election=NAME,MODE` for each exception to the manager
default. The mode has no effect if election is disabled.

| Mode | On standby | After takeover |
| --- | --- | --- |
| `all` | Maintain the cache and reconcile | Continue running |
| `warm` | Start sources and coalesce keys | Reconcile the current queue |
| `leader` | Defer controller startup | Start sources, sync and reconcile |

Choose `all` only for work that may run concurrently on every replica.
A controller's typed worker pool follows its mode. Other background
tasks have their own policy. Aggregate readiness waits for every
controller, including those gated on leadership. A cold controller's
cache-sync deadline starts at takeover.

```sh
.build/controller-lab manager 8001 --watch --cache --share-informers \
  --leader-elect --leader-election-namespace=locks \
  --leader-election-id=mirror --leader-election-identity=replica-a \
  --controller=observer,v1,ConfigMap,dev,requests \
  --controller=writer,lab.example/v1,Greeting,dev,greeting \
  --controller-election=observer,all --controller-election=writer,warm
```

In Blood call `manager.set_controller_election("observer", .All)?`
after registration. Other values are `.Warm` and `.Leader`. Go uses
`Manager.SetControllerElection` and `ControllerAll`, `ControllerWarm` or
`ControllerLeader`. With shared informers, a cold subscriber to an active
watch joins from the latest complete snapshot. It receives subsequent
events in order and waits through an expired snapshot or unfinished
watch-list. The [handoff tests](../test/conformance/controller_election_shared_test.go)
also cover selected namespaces and a private child watch. The
[live comparison](../test/integration/envtest_controller_election_test.go)
deletes a key on standby. The warm controller receives the deletion
after takeover and the cold controller starts with the remaining keys.

An unclaimed Lease can be acquired immediately. Writes to an existing
Lease include its resourceVersion so competing updates can conflict.
If the leader sees a different holder, loses the Lease or misses the
renewal deadline, it cancels its controllers and exits nonzero. SIGTERM
and SIGINT stop the process cleanly and leave the Lease to expire by default.
Allow time for expiry and the next retry during a handoff.

Add `--leader-election-release-on-cancel` for faster planned handoffs.
The leader joins workers and servers, re-reads the Lease and conditionally
clears its own holder, preserving transitions and setting the duration to
one second. One write conflict permits a fresh ownership check and retry.
The effort is bounded by two seconds and the remaining renewal deadline.
A standby, failed leader or lost Lease cannot trigger this release. The
next replica must still tolerate normal expiry if release fails.

In Blood set `LeaderElection.release_on_cancel` on a signal-aware
`Manager.serve*` entry point. The lower-level `run*` methods reject the
option because a cancelled parent cannot perform the final request. In Go
set `LeaderElection.ReleaseOnCancel` for graceful parent cancellation.
The [control-plane test](../test/integration/envtest_release_test.go) passes
the same Lease and child through upstream Go, Blood, the Go reference and
standalone Greeting, then back to upstream Go.

### Release after a timeout

Set both `LeaderElection.release_on_cancel` and
`LeaderElection.release_on_timeout` to request the same handoff when the
[manager shutdown deadline](webhooks.md#set-a-manager-shutdown-deadline)
expires. The CLI accepts `--leader-election-release-on-timeout` only
alongside `--leader-election-release-on-cancel`. With no shutdown deadline
the additional option has no effect.

Both settings preserve the manager's timeout error. The second setting
allows release after the manager joins its cancelled tasks. It does not
grant authority after leadership loss or an unrelated failure.
[Shared tests](../test/conformance/election_release_timeout_test.go)
cover this contract. The [live comparison](../test/integration/envtest_webhook_drain_test.go)
checks the holder during and after a blocked admission review.

The [leader election protocol](https://pkg.go.dev/k8s.io/client-go/tools/leaderelection)
cannot prevent a previously submitted write from reaching the API server.
Keep reconciliation idempotent and use optimistic concurrency.
The [handoff test](../test/integration/election_test.go) forces a create conflict,
waits for a renewal, stops the leader and checks that its peer waits for
expiry before repairing an object. It covers both same-language pairs
and both directions between Go and Blood. It also checks both mixed pairs
when a stalled renewal forces the leader to stop.
