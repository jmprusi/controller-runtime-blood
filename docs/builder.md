# Compose a controller before registration

[All guides](README.md) · [Compatibility](../COMPATIBILITY.md) · [Project](../README.md)

A [ControllerBuilder](../pkg/builder/builder.blood) groups the primary
registration, watches, predicates, indexes and per-controller options.
For example, the [listener application](../test/bloodclient/src/listener.blood)
uses an annotation on a secondary ServiceAccount to name a root ConfigMap.

```blood
let config = controller_runtime.Registration.requests("8001", root, "watched=yes")
config.options(["--watch"])?
let builder = controller_runtime.ControllerBuilder.new(move config)
builder.name = "observe"
builder.config.workers = 2
builder.cache_sync_timeout_ms = 30_000
builder.watches(account, .RequestField { path: r#"metadata.annotations["lab.example/request"]"# })
builder.strip_managed_fields(account)
builder.index_field(account, "metadata.name")
manager.share_informers = true
builder.complete(mut manager, move policy)?
```

Pass a concrete `Resource` for each watch. Each `owns(child)` adds a
direct dependent. Use `owns_under` to register a deeper ownership edge.
`.Requests` and `.Handler` resolve application callbacks on `Managed`.
`.EventFields`, `.Fields` and `.Events` expose event-specific mappings and
indexed joins. Other options include metadata-only projection, a watch
filter, per-namespace selectors and controller election settings.

An empty name defaults to the lowercase primary kind. `complete` consumes
the policy and leaves the plan reusable. If a declaration fails, the
manager keeps its previous registrations. Checks that need the full
manager or API discovery still run at startup.

## Register controllers in code

The [Blood manager](../pkg/manager/manager.blood) takes one concrete reconciler
type per manager. Each instance can carry a different policy. The sample
[`Mirror`](../cmd/controller-lab/src/main.blood) implements `Reconciler` for writes and
`Managed` to build its event predicate. With a registration and registry
for each controller, the sample can start both like this.

```blood
let manager = controller_runtime.Manager.new<Mirror>()
manager.register("messages", move configMaps, Mirror { registry: messages })?
manager.register("owners", move people, Mirror { registry: owners })?
controller_runtime.Manager.run(move manager)?
```

To enable election in Blood, set `watching = true` on all registrations
and add this call before running the manager. All controllers must share
an endpoint. The first registration supplies the Lease credentials.

```blood
manager.elect(controller_runtime.LeaderElection {
    ns: "locks", id: "mirror", identity: "replica-a",
})?
```

In the [Go reference](../test/reference/manager.go), call
`Manager.Register(name, resource, policy)` for each controller, check
each error, then call `Manager.Run(ctx)`. Set `HealthProbeBindAddress`
to enable probes. Cancel the context to stop all controllers.
For election, enable `Options.Watch` and set `Manager.Election` to a
[`LeaderElection`](../test/reference/election.go) pointer with all three
timing fields explicitly populated in seconds.

For signal handling in Blood, replace the last line of the example with
`controller_runtime.Manager.serve(move manager, "127.0.0.1:8081")?`.
The [CLI](../cmd/controller-lab/src/main.blood) supplies `std.sys.Signals.Live` and
`std.sys.SystemProcess`. Blood 0.0.25 groups OS signal handling under the
`.Process` capability. Neither manager launches a helper process.
