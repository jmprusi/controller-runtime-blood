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

## Exercise RBAC with named users

The supervisor accepts repeatable `--user=NAME[,GROUP...]` options.
For example, the [native test client](../../test/nativeclient/src/users.blood)
uses two users. Supply absolute paths to trusted local binaries and a
fresh workspace.

```sh
.build/blood-envtest "$ASSETS" "$NEW_DIR" "$NATIVE_CLIENT" \
    --user=writer,operators,team-a --user=reader
```

```blood
let env = mirror.envtest.Environment.current()?
let writer = env.user_config("writer")?.client()?
defer mirror.runtime.ApiClient.close(move writer)
```

The server reads a static bearer token file at startup. Each user has a
separate random credential, UID `user-NAME`, and the requested groups.
Kubernetes adds `system:authenticated`. Use the fixture administrator
from `env.config()` to grant permissions with Roles and RoleBindings.
An unknown user fails without falling back to administrator credentials.
These users test API access inside one trusted process. They do not
isolate the child from other credentials in its private workspace.

Declare all users before startup. The launcher accepts up to 32 users
with up to 32 groups each. Use lowercase DNS labels (1–63 characters)
for names and groups. `blood-envtest`, `1`, `admin`, `system`, and
identities beginning with `system:` are reserved. Duplicate users and
repeated group names for one user are rejected.

## Install a single CRD

[install_crd](crd.blood) takes one complete JSON definition, creates it
once and waits for establishment and discovery of every served version.
An existing definition produces an error. The development checkout
provides the launcher and a working example through `make test-live-blood`.

## Install CRDs from files

Pass one or more local paths to [install_crds](install.blood). Use
[read_crd_files](manifest.blood) with the same options to obtain the
validated JSON definitions without connecting to a server.

```blood
let options = mirror.envtest.CRDInstallOptions {
    paths: ["config/crd/bases", "fixtures/overrides.yaml"],
    error_if_path_missing: true,
}
let definitions = mirror.envtest.install_crds(mut api, options)?
```

Paths are processed in order. A directory contributes its direct
`.yaml`, `.yml` and `.json` files in filename order. A file can contain
multiple documents. Unrelated Kubernetes objects are ignored. If a
definition occurs more than once, the last document wins and keeps
the first occurrence's position in the result. Missing paths are
skipped by default, as in Go envtest.

Use trusted, regular files. Explicit files with other extensions,
symlink entries, duplicate keys, YAML tags, anchors, aliases and
merge keys are rejected. The limits are 8 MiB per file or rendered CRD
and 64 MiB total input. Supply complete `apiextensions.k8s.io/v1`
definitions. The installer leaves conversion webhook settings as supplied.

All files are read and checked before any API writes. Existing CRDs
are replaced by resource-version-guarded PUT, with up to three
fresh-read retries on conflict. A changed UID stops the update.
The installer waits for establishment and discovery of every served
version and returns the observed objects. Set `max_time_ms` and
`poll_interval_ms` to adjust the shared readiness wait. Their defaults
are 10,000 ms and 100 ms. Earlier writes remain in place if a later
operation fails. The installer does not delete resources.

## Clean up CRDs

Pass the observed definitions, or a subset, to
[`uninstall_crds`](cleanup.blood) to request their deletion explicitly.
This can also remove definitions that existed before installation.
Deleting a CRD also deletes its custom resources.

```blood
mirror.envtest.uninstall_crds(mut api, definitions)?
```

For automatic cleanup use [`with_crds`](cleanup.blood). The callback
receives the client and the observed definitions, and returns a
`Result<T, mirror.runtime.Error>`. For example, `check_meter` in the
[native fixture](../../test/nativeclient/src/manifests.blood) reads the
new CRD and returns the UID of another definition.

```blood
let uid = mirror.envtest.with_crds<str>(mut api, options) { mut client, move fixtures =>
    try check_meter(mut client, fixtures)
}?
```

The scope records only successful creates with a confirmed identity.
It requests their deletion on return, including ordinary setup and
callback errors. It leaves pre-existing CRDs and any updates to them
in place. A setup or callback failure takes precedence over cleanup
errors. If execution traps or the process is killed, only the supervisor's
disposal of the control plane can ensure cleanup.

Both helpers read each CRD again, refuse replacement UIDs, and send
DELETE with the current UID and resourceVersion. Absent and already
terminating definitions are accepted. Deletion is asynchronous. Neither
helper removes finalizers. If the test needs confirmed absence before
reusing the name, poll GET with a deadline as in the native fixture.
