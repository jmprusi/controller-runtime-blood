# Blood commands

Run `make` at the repository root to build the commands and
[examples](../examples/). The executables go in `.build/`.

| Command | Purpose |
| --- | --- |
| [controller-lab](controller-lab/) | Run sample controllers and exercise the runtime in the shared conformance tests |
| [crdgen](crdgen/) | Generate [typed Blood bindings](../docs/generation.md) from CRDs and OpenAPI schemas |
| [webhookcert](webhookcert/) | Issue [short-lived lab credentials](../examples/greeting/README.md) for a webhook |
| [blood-envtest](blood-envtest/) | Start a [disposable control plane](../docs/envtest.md) and run a test executable |

To write an operator, depend on the [packages](../pkg/) directly. A custom
operator can run as a single native executable without any of these commands.
