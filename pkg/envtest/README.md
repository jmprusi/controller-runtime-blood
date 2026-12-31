# controller_runtime.envtest

This optional [test package](package.blood) connects a Blood executable
to a disposable control plane started by `blood-envtest` or to an
explicitly supplied test API. It depends
on [ctrl](../ctrl/) and [controller_runtime](../). Production operators can omit it.

```blood
let config = controller_runtime.envtest.Environment.current()?.config()?
let api = config.client()?
defer controller_runtime.ApiClient.close(move api)
let installed = controller_runtime.envtest.install_crd(mut api, definition_json)?
```

[Environment.current](environment.blood) requires the launcher's loopback
endpoint and private credentials directory. It does not read a default
kubeconfig. Use the same config to start an operator with `ctrl`.

## Attach to an existing test control plane

Pass a trusted `ctrl.Config` to [`with_attached`](attach.blood). The
scope opens a fresh client with the supplied TLS settings and credentials,
verifies core v1 discovery, runs the callback and closes that client.
It never starts or stops the control plane, creates users or looks up
an ambient kubeconfig. The caller retains its original configuration.
**Writes by the callback go directly to the selected API.**

```blood
let options = controller_runtime.envtest.AttachOptions {
    crds: controller_runtime.envtest.CRDInstallOptions {
        paths: ["fixtures/notes.yaml"],
        error_if_path_missing: true,
    },
    cleanup: .CreatedOnly,
}
let count = controller_runtime.envtest.with_attached<u64>(config, options) { mut _api, move definitions =>
    Result.Ok(definitions.len())
}?
```

Use `AttachOptions {}` to skip CRD installation. When paths are supplied,
the installer can update existing definitions. Cleanup runs on ordinary
callback return or error and never rolls back updates.

| Cleanup setting | Definitions requested for deletion |
| --- | --- |
| `.Keep` (default) | None |
| `.CreatedOnly` | Only definitions created in this scope |
| `.AllInstalled` | Every installed definition, **including pre-existing ones**, as with Go envtest's `CleanUpAfterUse` |

If setup fails, either deletion mode targets only confirmed new CRDs.
Deletion checks the UID and current revision and does not wait for
finalizers. **Removing a CRD also removes its instances in every namespace.**

The attached installer does not configure admission webhooks. It rejects
conversion policies and webhook conversion in CRD manifests because the API
server may run on another host. See the [attachment fixture](https://github.com/jmprusi/controller-runtime-blood/blob/main/test/nativeclient/src/attach.blood)
for an update across two scopes and an independent check that the original
owner can still reach its API.

## Exercise RBAC with named users

The supervisor accepts repeatable `--user=NAME[,GROUP...]` options.
For example, the [native test client](https://github.com/jmprusi/controller-runtime-blood/blob/main/test/nativeclient/src/users.blood)
uses two users. Supply absolute paths to trusted local binaries and a
fresh workspace.

```sh
.build/blood-envtest "$ASSETS" "$NEW_DIR" "$NATIVE_CLIENT" \
    --user=writer,operators,team-a --user=reader
```

```blood
let env = controller_runtime.envtest.Environment.current()?
let writer = env.user_config("writer")?.client()?
defer controller_runtime.ApiClient.close(move writer)
```

The server reads a static bearer token file at startup. Each user has a
separate random credential, UID `user-NAME`, and the requested groups.
Kubernetes adds `system:authenticated`. Use the fixture administrator
from `env.config()` to grant permissions with Roles and RoleBindings.
An unknown user fails without falling back to administrator credentials.
These users test API access inside one trusted process. They do not
isolate the child from other credentials in its private workspace.

Declare all bearer-token users before startup. The launcher accepts up to 32 users
with up to 32 groups each. Use lowercase DNS labels (1–63 characters)
for names and groups. `blood-envtest`, `1`, `admin`, `system`, and
identities beginning with `system:` are reserved. Duplicate users and
repeated group names for one user are rejected.

## Issue a certificate after startup

A trusted child of `blood-envtest` can
[`issue_user`](issue_user.blood) while the API is running. This needs no
additional launch flags and does not change the token file.

```blood
let env = controller_runtime.envtest.Environment.current()?
let analyst = env.issue_user("analyst", ["team-blue", "observers"])?
defer controller_runtime.envtest.IssuedUser.cleanup(move analyst)?
let client = analyst.config()?.client()?
defer controller_runtime.ApiClient.close(move client)
```

The name and groups follow the same rules as startup users. Choose an
identity distinct from all startup users. Each call generates a fresh
P-256 key and a client certificate valid for 15 minutes, backdated by 30
seconds. Kubernetes reads the name from the common name and groups from
organizations. RBAC grants apply to these names and groups across all
credentials. The [live fixture](https://github.com/jmprusi/controller-runtime-blood/blob/main/test/nativeclient/src/issue_user.blood)
checks that granting one group access to a single ConfigMap leaves a
second user without access.

The supervisor creates an independent, disposable client CA. Its signing
key stays in the supervisor's private server directory. Only use this
facility with **trusted administrator-level test code**. It is unavailable
through `with_attached`. The client uses the launcher's verified loopback
HTTPS endpoint and serving CA via an explicit, private file-backed config.
No ambient configuration is consulted.

Stop clients and managers before cleaning up the user handle. Cleanup
unlinks its own certificate, private key and config. It cannot revoke
copies already loaded by clients or terminate existing connections.
The supervisor removes the full workspace on normal shutdown.

## Install a single CRD

[install_crd](crd.blood) takes one complete JSON definition, creates it
once and waits for establishment and discovery of every served version.
An existing definition produces an error. The development checkout
provides the launcher and a working example through `make test-live-blood`.

## Combine in-memory definitions with files

Supply each generated resource as one complete v1 JSON object. Set
`CRDInstallOptions.definitions` for CRDs and
`WebhookInstallOptions.configurations` for mutating and validating
webhook configurations. The installer reads the strings directly. It
does not create temporary manifest files. The HTTPS listener still uses
a temporary serving key and certificate.

```blood
let options = controller_runtime.envtest.CRDInstallOptions {
    definitions: [meter_json],
    paths: ["config/crd/tags.yaml"],
    error_if_path_missing: true,
}
let installed = controller_runtime.envtest.install_crds(mut api, options)?
```

An empty `paths` list selects only the supplied objects. In a mixed
CRD batch, inline definitions keep their order and come before the
file results. Avoid specifying an inline identity twice or repeating it
on disk. Both fail before installation. File-only overrides still follow
the rules below. The 8 MiB per object and 64 MiB total input limits
apply across both sources. In-memory CRDs use the same conversion checks,
discovery waits and cleanup rules as file input.

## Install CRDs from files

Pass one or more local paths to [install_crds](install.blood). Use
[read_crd_files](manifest.blood) with the same options to obtain the
validated JSON definitions without connecting to a server.

```blood
let options = controller_runtime.envtest.CRDInstallOptions {
    paths: ["config/crd/bases", "fixtures/overrides.yaml"],
    error_if_path_missing: true,
}
let definitions = controller_runtime.envtest.install_crds(mut api, options)?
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
definitions. By default the installer leaves conversion settings as supplied.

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
controller_runtime.envtest.uninstall_crds(mut api, definitions)?
```

For automatic cleanup use [`with_crds`](cleanup.blood). The callback
receives the client and the observed definitions, and returns a
`Result<T, controller_runtime.Error>`. For example, `check_meter` in the
[native fixture](https://github.com/jmprusi/controller-runtime-blood/blob/main/test/nativeclient/src/manifests.blood) reads the
new CRD and returns the UID of another definition.

```blood
let uid = controller_runtime.envtest.with_crds<str>(mut api, options) { mut client, move fixtures =>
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

## Install local admission webhooks

[`prepare_webhooks`](webhook_tls.blood) accepts
[in-memory JSON](#combine-in-memory-definitions-with-files) alongside
trusted files and directories using the same size limits as the CRD reader.
Inline and file-based service targets are rewritten to the same loopback
endpoint and CA. Use the same options with `prepared.reload`.
Missing paths fail unless `ignore_error_if_path_missing` is set. Supply
named `admissionregistration.k8s.io/v1` mutating and validating webhook
configurations. A duplicate kind and name is an error.

Preparation picks an available loopback port and writes a short-lived
P-256 serving certificate and private key into a new private directory
under the working directory. Start the server promptly. A competing
bind between preparation and startup can take the selected port.

```blood
let prepared = controller_runtime.envtest.prepare_webhooks(controller_runtime.envtest.WebhookInstallOptions {
    paths: ["config/webhook"],
})?
defer controller_runtime.envtest.PreparedWebhooks.cleanup(move prepared)?
let started = controller_runtime.WebhookStarted.new()
let server = prepared.server(started)
provide { FixtureHooks } {
    scope {
        let worker = fork { try server.run() }
        defer std.tasks.Task.cancel(move worker)
        let deadline = std.sys.Clock.now() + 5_000_000_000
        while !started.is_started() {
            if std.sys.Clock.now() >= deadline {
                fail controller_runtime.Error { message: "webhook startup timeout" }
            }
            std.tasks.sleep(std.time.millis(10)) ?? fail controller_runtime.Error { message: "cancelled" }
        }
        let installed = prepared.install(mut api)?
    }
}
```

See the [complete listener and dry-run checks](https://github.com/jmprusi/controller-runtime-blood/blob/main/test/nativeclient/src/webhooks.blood)
for the `FixtureHooks` layer and the bounded startup wait. Each
`clientConfig.service` needs a name, namespace and path. Both
`mutate-fixture` and `/mutate-fixture` resolve to the same route.
The installer replaces the service with a direct HTTPS URL under
`127.0.0.1` and injects its own CA. An explicit URL must already point
to that listener. External targets and ambiguous routes are rejected.

[`install`](webhook_install.blood) creates or updates mutators before
validators and checks that GET returns each acknowledged UID. Call
`prepared.reload(options)?` before reinstalling revised files on the
same listener. The defaults for `max_time_ms` and `poll_interval_ms` are
10,000 and 100. Admission caches may still need time to observe the new
rules. Use bounded dry-run probes to confirm the expected response
without persisting a test object. Cleanup removes certificate files
after the server stops. Webhook configurations remain until the test
control plane is discarded or the test explicitly deletes them.

## Route CRD conversion through the listener

Start the prepared listener with a handler for `/convert`. Pass its
[conversion policy](conversion.blood) to `install_crds` or `with_crds`
while the listener is running.

```blood
let options = controller_runtime.envtest.CRDInstallOptions {
    paths: ["config/crd/bases"],
    error_if_path_missing: true,
    conversion: .Some(prepared.conversion_for(scheme)),
}
let definitions = controller_runtime.envtest.install_crds(mut api, options)?
```

The policy borrows the listener settings and scheme. It selects a CRD
when at least two of its versions match the registered group, kind and
scope, including every served or storage version. It removes
`spec.conversion` from unselected CRDs. To handle every kind yourself,
use `prepared.conversion_all()` instead, corresponding to Go envtest's
`IgnoreSchemeConvertible`. Both policies leave CRDs with
`spec.preserveUnknownFields: true` unchanged.

For each selected CRD the installer replaces the conversion settings
with the prepared listener's loopback HTTPS URL and CA. All rewrites
finish before the first API call. Neither `read_crd_files` nor the
single-definition `install_crd` rewrites conversion.

The handler accepts `ConversionReview` v1, so only that envelope version
is advertised. The custom resource can still use a beta version. The
[round-trip fixture](https://github.com/jmprusi/controller-runtime-blood/blob/main/test/nativeclient/src/conversion.blood)
creates an Example in v1beta1, reads its stored v1 representation, and
checks the same UID and value when reading v1beta1 again.
