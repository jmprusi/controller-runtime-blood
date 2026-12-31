# Operator guides

Run shell commands from the repository root unless a guide changes directories.
For a first controller, start with the [minimal example](../examples/minimal/) or the [standalone SDK](SDK.md).

- [Start a Blood operator](getting-started.md)
- [Port a Go operator to Blood](porting.md)
- [Find an upstream package](upstream-packages.md)
- [Generate a binding from a CRD](generation.md)
- [Reuse the operator API](operators.md)
- [Read typed fields and retain the original object](typed-client.md)
- [Test a reconciler offline](fake.md)
- [Admission, authentication and conversion webhooks](webhooks.md)
- [Native test launcher](envtest.md)
- [Testing and compatibility](testing.md)
- [Generic Kubernetes client](client.md)
- [Run multiple controllers](manager.md)
- [Share list and watch requests](cache.md)
- [Run background tasks](lifecycle.md)
- [Health, readiness and shutdown](observability.md)
- [Compose a controller before registration](builder.md)
- [Reconcile a resource kind](controllers.md)
