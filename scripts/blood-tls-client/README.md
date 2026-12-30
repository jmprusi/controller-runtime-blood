# TLS client authentication for disposable Kubernetes fixtures

This extension targets the pinned [Blood 0.0.25 TLS package](https://github.com/anomalyco/blood/tree/v0.0.25/pkg/tls).
The upstream package and this extension are **pre-alpha and unaudited**.
Use only local test credentials. The Blood release is distributed under
the MIT license. Setup keeps the license with both copies.

## How it is built

`make setup-blood` verifies the source archive, installs the stock TLS
sources without the I/O adapters and then runs
[setup-client-tls.sh](../setup-client-tls.sh). It applies
[tls.patch](tls.patch) with zero fuzz to a separate copy and adds
[client_auth.blood](client_auth.blood), [server_auth.blood](server_auth.blood)
and [client_issuer.blood](client_issuer.blood).
The workspace links this copy.
Exported operators contain the assembled sources, the patch and license.
No additional tool or network connection is required at runtime.

The patch adds a client-usage variant of the X.509 checks and passes a
borrowed identity through an authenticated handshake step. It preserves
the ordinary anonymous client path and the server usage checks.
The [runtime](../../pkg/client/transport/secure.blood) obtains a fresh independent
signing seed per authenticated connection. The extension reuses the
package's PEM parser, signing implementation, transcript logic and TLS
record encoder. Client proofs follow [RFC 8446 section 4.4](https://www.rfc-editor.org/rfc/rfc8446.html#section-4.4).

The optional webhook server path requests a client certificate during the
initial handshake. It verifies the chain against the configured client CA,
requires the leaf to specify client authentication, and checks the client
signature and Finished before accepting application data. It shares the
package's parser, chain verifier, transcript and signature verification
routines. The [interoperability suite](../../test/conformance/webhook_client_auth_test.go)
uses Go TLS clients. The [admission test](../../test/integration/envtest_webhook_mtls_test.go)
also checks the identity supplied by a disposable kube-apiserver.

The [native envtest fixture](../../pkg/envtest/issue_user.blood) uses the
issuer helper to write P-256 client certificates with a common name,
one organization per group, digital signature usage and the clientAuth
extended key usage. The helper uses the pinned X.509 writer's DER,
issuer checks and signing routines. Only the disposable test supervisor
creates its CA. Serving and service-account keys remain separate.

## Limits

Only a compatible in-handshake CertificateRequest can select a configured
client identity. The server must pass certificate, name, signature and
Finished checks. A required HTTP/2 negotiation must also succeed. Key
material is shared through linear handles. The last release wipes the
parsed private key. No claim is made that every temporary copy made by
a YAML parser or the operating system can be erased.

The supported input profile is documented in the
[client guide](../../docs/client.md#use-a-client-certificate). With file reload enabled,
the client checks each new pair against the initial leaf subject before
opening a new connection. Existing TLS streams continue with their original
identity. There is no post-handshake authentication, background polling, encrypted
key support or support for nonempty OID filters. Uncommon X.509 profiles
can be rejected by Blood's stricter parser.

Run `make test-client-cert` for the [shared TLS cases](../../test/conformance/client_certificate_test.go).
`make test-envtest` checks [the user identity, namespace access and election](../../test/integration/envtest_client_certificate_test.go),
[the certificate ID recorded after renewal](../../test/integration/envtest_client_reload_test.go)
and [multiple workloads with watch-only access](../../test/integration/envtest_rollout_test.go)
against a disposable API server.
