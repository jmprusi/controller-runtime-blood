# mirror.envtest

This optional [test package](package.blood) connects a Blood executable
to a disposable control plane started by `blood-envtest`. It depends
on [ctrl](../ctrl/) and [mirror](../). Production operators can omit it.

```blood
let config = mirror.envtest.Environment.current()?.config()?
let api = config.client()?
defer mirror.runtime.ApiClient.close(move api)
let installed = mirror.envtest.install_crd(mut api, definition_json)?
```

[Environment.current](environment.blood) requires the launcher's loopback
endpoint and private credentials directory. It does not read a default
kubeconfig. Use the same config to start an operator with `ctrl`.

[install_crd](crd.blood) takes one complete JSON definition, creates it
once and waits for establishment and discovery of every served version.
An existing definition produces an error. The development checkout
provides the launcher and a working example through `make test-live-blood`.
